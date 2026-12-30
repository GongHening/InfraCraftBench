// Package kvp is the grader-side KVP client codec. It reads only a variant's
// kvp.json, like the Python codec in infrastructure/cbtools/protocols/kvp.py.
package kvp

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
)

const HeaderBytes = 14

type Schema struct {
	Magic       uint16
	LenInclSelf bool
	MaxFrame    int
	RespBit     uint8
	Opcode      map[string]uint8
	OpName      map[uint8]string
	StatusCode  map[string]uint16
	StatusName  map[uint16]string
	Definite    map[string]bool // statusCodes[].definite: the request had a definite outcome (the table of kvp.json)
	CapBit      map[string]uint
	FlagMask    map[string]map[string]uint16
	AllCaps     uint64

	// The layout of response bodies after Status, as kvp.json lists it (see BodyEnd).
	ErrorBody      []Field            // errorBody: what every response that is not OK carries first
	ErrorFields    map[string][]Field // statusCodes[].errorFields: what a status adds after ErrorBody
	ResponseFields map[string][]Field // messages[].response.fields: the body of an OK response, by message name
}

// Field is one field of a message body in kvp.json: a fixed-size unsigned integer (uint8, uint16,
// uint32, uint64), a byte string (bytes: a uint32 length and then that many bytes) or an array (a uint32
// count and then that many items, each made of Items). A field with PresentIf exists only when a request
// flag of that name is set; a response has no flags, so a response never carries one.
type Field struct {
	Name      string  `json:"name"`
	Type      string  `json:"type"`
	PresentIf string  `json:"presentIf"`
	Items     []Field `json:"items"`
}

// BodyEnd walks fields over body from off and returns the offset after the last of them. ok is false when
// the body is too short for them or a field has a type this package does not know.
func BodyEnd(fields []Field, body []byte, off int) (end int, ok bool) {
	for _, f := range fields {
		if f.PresentIf != "" {
			continue
		}
		switch f.Type {
		case "uint8":
			off++
		case "uint16":
			off += 2
		case "uint32":
			off += 4
		case "uint64":
			off += 8
		case "bytes", "array":
			if off+4 > len(body) {
				return off, false
			}
			n := int(binary.BigEndian.Uint32(body[off:]))
			off += 4
			if f.Type == "bytes" {
				if n > len(body)-off {
					return off, false
				}
				off += n
				break
			}
			for i := 0; i < n; i++ {
				next, ok := BodyEnd(f.Items, body, off)
				if !ok {
					return next, false
				}
				if next == off { // items of no size: nothing is left to check
					break
				}
				off = next
			}
		default:
			return off, false
		}
		if off > len(body) {
			return off, false
		}
	}
	return off, true
}

type doc struct {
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
	Capabilities []struct {
		Name string `json:"name"`
		Bit  uint   `json:"bit"`
	} `json:"capabilities"`
	StatusCodes []struct {
		Name        string  `json:"name"`
		Code        uint16  `json:"code"`
		Definite    bool    `json:"definite"`
		ErrorFields []Field `json:"errorFields"`
	} `json:"statusCodes"`
	ErrorBody []Field `json:"errorBody"`
	Messages  []struct {
		Name    string `json:"name"`
		Opcode  uint8  `json:"opcode"`
		Request struct {
			Flags []struct {
				Name string `json:"name"`
				Mask uint16 `json:"mask"`
			} `json:"flags"`
		} `json:"request"`
		Response struct {
			Fields []Field `json:"fields"`
		} `json:"response"`
	} `json:"messages"`
}

func Load(path string) (*Schema, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var d doc
	if err := json.Unmarshal(raw, &d); err != nil {
		return nil, err
	}
	s := &Schema{
		LenInclSelf: d.Framing.LengthField.IncludesItself,
		MaxFrame:    d.Framing.MaxFrameBytes,
		RespBit:     uint8(d.Framing.ResponseOpcodeBit),
		Opcode:      map[string]uint8{},
		OpName:      map[uint8]string{},
		StatusCode:  map[string]uint16{},
		StatusName:  map[uint16]string{},
		Definite:    map[string]bool{},
		CapBit:      map[string]uint{},
		FlagMask:    map[string]map[string]uint16{},

		ErrorBody:      d.ErrorBody,
		ErrorFields:    map[string][]Field{},
		ResponseFields: map[string][]Field{},
	}
	for _, h := range d.Framing.Header {
		if h.Name == "Magic" && h.Value != nil {
			s.Magic = uint16(*h.Value)
		}
	}
	for _, c := range d.Capabilities {
		s.CapBit[c.Name] = c.Bit
		s.AllCaps |= 1 << c.Bit
	}
	for _, st := range d.StatusCodes {
		s.StatusCode[st.Name] = st.Code
		s.StatusName[st.Code] = st.Name
		s.Definite[st.Name] = st.Definite
		if len(st.ErrorFields) > 0 {
			s.ErrorFields[st.Name] = st.ErrorFields
		}
	}
	for _, m := range d.Messages {
		s.Opcode[m.Name] = m.Opcode
		s.OpName[m.Opcode] = m.Name
		s.FlagMask[m.Name] = map[string]uint16{}
		s.ResponseFields[m.Name] = m.Response.Fields
		for _, f := range m.Request.Flags {
			s.FlagMask[m.Name][f.Name] = f.Mask
		}
	}
	return s, nil
}

// Request is one operation to encode.
type Request struct {
	Op       string // HELLO, PING, GET, PUT, DELETE, SCAN, STATS
	Key      []byte
	Value    []byte
	Cond     bool
	Expected uint64
	TTLMs    uint64 // 0 = no TTL flag
	// Session write (F1-D4 and deeper): the SESSION flag with ClientId and Seq.
	Session       bool
	ClientID, Seq uint64
	// SCAN
	Start, End, Cursor []byte
	Limit              uint32
}

// Append encodes req as a frame with RequestId rid and appends it to b.
func (s *Schema) Append(b []byte, rid uint64, req *Request) []byte {
	start := len(b)
	b = binary.BigEndian.AppendUint32(b, 0)
	var flags uint16
	switch req.Op {
	case "PUT":
		if req.Cond {
			flags |= s.FlagMask["PUT"]["CONDITIONAL"]
		}
		if req.TTLMs > 0 {
			flags |= s.FlagMask["PUT"]["TTL"]
		}
		if req.Session {
			flags |= s.FlagMask["PUT"]["SESSION"]
		}
	case "DELETE":
		if req.Cond {
			flags |= s.FlagMask["DELETE"]["CONDITIONAL"]
		}
		if req.Session {
			flags |= s.FlagMask["DELETE"]["SESSION"]
		}
	}
	b = binary.BigEndian.AppendUint16(b, s.Magic)
	b = append(b, 1, s.Opcode[req.Op])
	b = binary.BigEndian.AppendUint16(b, flags)
	b = binary.BigEndian.AppendUint64(b, rid)
	switch req.Op {
	case "HELLO":
		b = append(b, 1, 1)
		b = binary.BigEndian.AppendUint64(b, s.AllCaps)
		b = appendBytes(b, []byte("idload"))
	case "GET":
		b = appendBytes(b, req.Key)
	case "PUT":
		b = appendBytes(b, req.Key)
		b = appendBytes(b, req.Value)
		if req.Cond {
			b = binary.BigEndian.AppendUint64(b, req.Expected)
		}
		if req.TTLMs > 0 {
			b = binary.BigEndian.AppendUint64(b, req.TTLMs)
		}
		if req.Session {
			b = binary.BigEndian.AppendUint64(b, req.ClientID)
			b = binary.BigEndian.AppendUint64(b, req.Seq)
		}
	case "DELETE":
		b = appendBytes(b, req.Key)
		if req.Cond {
			b = binary.BigEndian.AppendUint64(b, req.Expected)
		}
		if req.Session {
			b = binary.BigEndian.AppendUint64(b, req.ClientID)
			b = binary.BigEndian.AppendUint64(b, req.Seq)
		}
	case "SCAN":
		b = appendBytes(b, req.Start)
		b = appendBytes(b, req.End)
		b = binary.BigEndian.AppendUint32(b, req.Limit)
		b = appendBytes(b, req.Cursor)
	}
	payload := len(b) - start - 4
	lv := uint32(payload)
	if s.LenInclSelf {
		lv += 4
	}
	binary.BigEndian.PutUint32(b[start:], lv)
	return b
}

func appendBytes(b, v []byte) []byte {
	b = binary.BigEndian.AppendUint32(b, uint32(len(v)))
	return append(b, v...)
}

// Response is a decoded response. Value and Entries alias the frame buffer.
type Response struct {
	RID     uint64
	Op      string
	Status  string
	Version uint64
	Value   []byte
	Entries []Entry
	Cursor  []byte
	Fields  [4]uint64 // STATS, HELLO capabilities
	// LeaderHint of a NOT_LEADER response: the leader's KVP address, empty if unknown.
	LeaderHint string
}

type Entry struct {
	Key     []byte
	Version uint64
	Value   []byte
}

var ErrProtocol = errors.New("protocol error")

// ReadResponse reads and decodes one response frame.
func (s *Schema) ReadResponse(r *bufio.Reader, buf []byte) (*Response, []byte, error) {
	var lb [4]byte
	if _, err := io.ReadFull(r, lb[:]); err != nil {
		return nil, buf, err
	}
	n := int64(binary.BigEndian.Uint32(lb[:]))
	if s.LenInclSelf {
		n -= 4
	}
	if n < HeaderBytes || n > int64(s.MaxFrame) {
		return nil, buf, fmt.Errorf("%w: bad response length %d", ErrProtocol, n)
	}
	if cap(buf) < int(n) {
		buf = make([]byte, n)
	}
	buf = buf[:n]
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, buf, err
	}
	if binary.BigEndian.Uint16(buf) != s.Magic {
		return nil, buf, fmt.Errorf("%w: bad magic", ErrProtocol)
	}
	opcode := buf[3]
	resp := &Response{RID: binary.BigEndian.Uint64(buf[6:])}
	resp.Op = s.OpName[opcode&^s.RespBit]
	body := buf[HeaderBytes:]
	if len(body) < 2 {
		return nil, buf, fmt.Errorf("%w: short body", ErrProtocol)
	}
	code := binary.BigEndian.Uint16(body)
	name, ok := s.StatusName[code]
	if !ok {
		name = fmt.Sprintf("UNKNOWN(%d)", code)
	}
	resp.Status = name
	if name == "NOT_LEADER" {
		d := &dec{b: body, off: 2}
		d.bytes() // Message
		resp.LeaderHint = string(d.bytes())
		if d.bad {
			return nil, buf, fmt.Errorf("%w: malformed NOT_LEADER response", ErrProtocol)
		}
	}
	if name != "OK" {
		return resp, buf, nil
	}
	d := &dec{b: body, off: 2}
	switch resp.Op {
	case "GET":
		resp.Version = d.u64()
		resp.Value = d.bytes()
	case "PUT", "DELETE":
		resp.Version = d.u64()
	case "SCAN":
		cnt := d.u32()
		for i := uint32(0); i < cnt && !d.bad; i++ {
			e := Entry{Key: d.bytes(), Version: d.u64(), Value: d.bytes()}
			resp.Entries = append(resp.Entries, e)
		}
		resp.Cursor = d.bytes()
	case "STATS":
		for i := 0; i < 4; i++ {
			resp.Fields[i] = d.u64()
		}
	case "HELLO":
		d.u8()
		resp.Fields[0] = d.u64()
	}
	if d.bad {
		return nil, buf, fmt.Errorf("%w: malformed %s response", ErrProtocol, resp.Op)
	}
	return resp, buf, nil
}

type dec struct {
	b   []byte
	off int
	bad bool
}

func (d *dec) need(n int) bool {
	if d.bad || d.off+n > len(d.b) {
		d.bad = true
		return false
	}
	return true
}
func (d *dec) u8() uint8 {
	if !d.need(1) {
		return 0
	}
	d.off++
	return d.b[d.off-1]
}
func (d *dec) u32() uint32 {
	if !d.need(4) {
		return 0
	}
	d.off += 4
	return binary.BigEndian.Uint32(d.b[d.off-4:])
}
func (d *dec) u64() uint64 {
	if !d.need(8) {
		return 0
	}
	d.off += 8
	return binary.BigEndian.Uint64(d.b[d.off-8:])
}
func (d *dec) bytes() []byte {
	n := int(d.u32())
	if !d.need(n) {
		return nil
	}
	d.off += n
	return d.b[d.off-n : d.off]
}
