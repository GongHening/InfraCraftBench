// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package proto holds the KVP constants of one variant, read from the
// variant's kvp.json, plus small helpers to decode request bodies and
// encode responses.
package proto

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
)

// Internal operation indexes, independent of the variant's opcode values.
const (
	OpHello = iota
	OpPing
	OpGet
	OpPut
	OpDelete
	OpScan
	OpStats
	NumOps
	OpUnknown = NumOps // label value UNKNOWN
)

var OpNames = [...]string{"HELLO", "PING", "GET", "PUT", "DELETE", "SCAN", "STATS", "UNKNOWN"}

// Status names in a fixed internal order.
const (
	StOK = iota
	StNotFound
	StVersionMismatch
	StBadRequest
	StFrameTooLarge
	StKeyTooLarge
	StValueTooLarge
	StUnsupported
	StOverloaded
	StNoSpace
	StInternal
	StUnavailable
	StNotLeader      // replicated tasks only
	StTimeout        // replicated tasks only
	StSessionExpired // replicated tasks only
	StWrongShard     // sharded tasks only
	NumStatuses
)

var StatusNames = [...]string{"OK", "NOT_FOUND", "VERSION_MISMATCH", "BAD_REQUEST", "FRAME_TOO_LARGE",
	"KEY_TOO_LARGE", "VALUE_TOO_LARGE", "UNSUPPORTED", "OVERLOADED", "NO_SPACE", "INTERNAL", "UNAVAILABLE",
	"NOT_LEADER", "TIMEOUT", "SESSION_EXPIRED", "WRONG_SHARD"}

const HeaderBytes = 14

type Schema struct {
	Magic       uint16
	LenInclSelf bool
	MaxFrame    int
	RespBit     uint8
	OpByCode    [256]int // opcode -> internal op, or -1
	CodeByOp    [NumOps]uint8
	StatusCode  [NumStatuses]uint16
	HasStatus   [NumStatuses]bool
	CapBit      map[string]uint
	CapMask     uint64 // all capabilities this server implements
	FlagMasks   [NumOps]map[string]uint16
	FlagAll     [NumOps]uint16 // union of defined flag bits
	FlagCap     [NumOps]map[uint16]uint64
	OpCap       [NumOps]uint64 // capability mask required by the operation itself
	KeyMax      int
	ValueMax    int
	ScanMin     int
	ScanMax     int
	NameMax     int
	CursorMax   int
}

type jsonDoc struct {
	Framing struct {
		LengthField struct {
			IncludesItself bool `json:"includesItself"`
		} `json:"lengthField"`
		MaxFrameBytes int `json:"maxFrameBytes"`
		Header        []struct {
			Name  string `json:"name"`
			Value *int   `json:"value"`
		} `json:"header"`
		ResponseOpcodeBit int `json:"responseOpcodeBit"`
	} `json:"framing"`
	Limits struct {
		KeyMaxBytes    int `json:"keyMaxBytes"`
		ValueMaxBytes  int `json:"valueMaxBytes"`
		ScanLimitMin   int `json:"scanLimitMin"`
		ScanLimitMax   int `json:"scanLimitMax"`
		NameMaxBytes   int `json:"nameMaxBytes"`
		CursorMaxBytes int `json:"cursorMaxBytes"`
	} `json:"limits"`
	Capabilities []struct {
		Name string `json:"name"`
		Bit  uint   `json:"bit"`
	} `json:"capabilities"`
	StatusCodes []struct {
		Name string `json:"name"`
		Code uint16 `json:"code"`
	} `json:"statusCodes"`
	Messages []struct {
		Name               string `json:"name"`
		Opcode             uint8  `json:"opcode"`
		RequiresCapability string `json:"requiresCapability"`
		Request            struct {
			Flags []struct {
				Name       string `json:"name"`
				Mask       uint16 `json:"mask"`
				Capability string `json:"capability"`
			} `json:"flags"`
		} `json:"request"`
	} `json:"messages"`
}

func Load(raw []byte) (*Schema, error) {
	var d jsonDoc
	if err := json.Unmarshal(raw, &d); err != nil {
		return nil, err
	}
	s := &Schema{
		LenInclSelf: d.Framing.LengthField.IncludesItself,
		MaxFrame:    d.Framing.MaxFrameBytes,
		RespBit:     uint8(d.Framing.ResponseOpcodeBit),
		CapBit:      map[string]uint{},
		KeyMax:      d.Limits.KeyMaxBytes,
		ValueMax:    d.Limits.ValueMaxBytes,
		ScanMin:     d.Limits.ScanLimitMin,
		ScanMax:     d.Limits.ScanLimitMax,
		NameMax:     d.Limits.NameMaxBytes,
		CursorMax:   d.Limits.CursorMaxBytes,
	}
	for _, h := range d.Framing.Header {
		if h.Name == "Magic" && h.Value != nil {
			s.Magic = uint16(*h.Value)
		}
	}
	for _, c := range d.Capabilities {
		s.CapBit[c.Name] = c.Bit
		s.CapMask |= 1 << c.Bit
	}
	statusIdx := map[string]int{}
	for i, n := range StatusNames {
		statusIdx[n] = i
	}
	for _, st := range d.StatusCodes {
		if i, ok := statusIdx[st.Name]; ok {
			s.StatusCode[i] = st.Code
			s.HasStatus[i] = true
		}
	}
	for i := range s.OpByCode {
		s.OpByCode[i] = -1
	}
	opIdx := map[string]int{}
	for i := 0; i < NumOps; i++ {
		opIdx[OpNames[i]] = i
	}
	for _, m := range d.Messages {
		i, ok := opIdx[m.Name]
		if !ok {
			return nil, fmt.Errorf("unknown message %s", m.Name)
		}
		s.OpByCode[m.Opcode] = i
		s.CodeByOp[i] = m.Opcode
		s.FlagMasks[i] = map[string]uint16{}
		s.FlagCap[i] = map[uint16]uint64{}
		for _, f := range m.Request.Flags {
			s.FlagMasks[i][f.Name] = f.Mask
			s.FlagAll[i] |= f.Mask
			s.FlagCap[i][f.Mask] = 1 << s.CapBit[f.Capability]
		}
		if m.RequiresCapability != "" {
			s.OpCap[i] = 1 << s.CapBit[m.RequiresCapability]
		}
	}
	return s, nil
}

// LengthField returns the Length value for a payload (Header+Body) of n bytes.
func (s *Schema) LengthField(n int) uint32 {
	if s.LenInclSelf {
		return uint32(n + 4)
	}
	return uint32(n)
}

// PayloadLen converts a Length value to the Header+Body size (may be negative).
func (s *Schema) PayloadLen(lv uint32) int64 {
	if s.LenInclSelf {
		return int64(lv) - 4
	}
	return int64(lv)
}

// Reader decodes body fields; any overrun sets Bad.
type Reader struct {
	B   []byte
	Off int
	Bad bool
}

func (r *Reader) need(n int) bool {
	if r.Bad || n < 0 || r.Off+n > len(r.B) {
		r.Bad = true
		return false
	}
	return true
}

func (r *Reader) U8() uint8 {
	if !r.need(1) {
		return 0
	}
	v := r.B[r.Off]
	r.Off++
	return v
}

func (r *Reader) U32() uint32 {
	if !r.need(4) {
		return 0
	}
	v := binary.BigEndian.Uint32(r.B[r.Off:])
	r.Off += 4
	return v
}

func (r *Reader) U64() uint64 {
	if !r.need(8) {
		return 0
	}
	v := binary.BigEndian.Uint64(r.B[r.Off:])
	r.Off += 8
	return v
}

// Bytes returns a sub-slice of the body (no copy).
func (r *Reader) Bytes() []byte {
	n := r.U32()
	if r.Bad || !r.need(int(n)) {
		return nil
	}
	v := r.B[r.Off : r.Off+int(n)]
	r.Off += int(n)
	return v
}

// Done reports whether the body was decoded exactly.
func (r *Reader) Done() bool { return !r.Bad && r.Off == len(r.B) }

// Writer appends response fields.
type Writer struct{ B []byte }

func (w *Writer) U8(v uint8)   { w.B = append(w.B, v) }
func (w *Writer) U16(v uint16) { w.B = binary.BigEndian.AppendUint16(w.B, v) }
func (w *Writer) U32(v uint32) { w.B = binary.BigEndian.AppendUint32(w.B, v) }
func (w *Writer) U64(v uint64) { w.B = binary.BigEndian.AppendUint64(w.B, v) }
func (w *Writer) Bytes(v []byte) {
	w.U32(uint32(len(v)))
	w.B = append(w.B, v...)
}
func (w *Writer) Str(v string) {
	w.U32(uint32(len(v)))
	w.B = append(w.B, v...)
}

// BeginFrame starts a response frame in w: Length (patched by EndFrame) and
// header. It returns the frame's start offset.
func (s *Schema) BeginFrame(w *Writer, opcode uint8, rid uint64) int {
	start := len(w.B)
	w.U32(0)
	w.U16(s.Magic)
	w.U8(1)
	w.U8(opcode)
	w.U16(0)
	w.U64(rid)
	return start
}

// EndFrame patches the Length of the frame that starts at start, given that
// extra more bytes of body will be written separately after w.B.
func (s *Schema) EndFrame(w *Writer, start int, extra int) {
	payload := len(w.B) - start - 4 + extra
	binary.BigEndian.PutUint32(w.B[start:], s.LengthField(payload))
}
