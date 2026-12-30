// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package raftlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"syscall"

	"kvref/internal/raft"
)

// The hard state (current term and vote) lives in raft-state.log. Each HST5
// record is appended with one write followed by fdatasync:
//
//	magic u32 | term u64 | voteLen u8 | vote [voteMax]byte | end u8 | crc32c u32 | marker
//
// The preallocated tail is zero. A power cut can leave just a prefix of the
// last write. The end byte proves the vote is complete even when its CRC
// is all zeros. Any surviving marker byte proves the entire CRC was written.
// The first record is always complete (sync before rename).
const (
	hsLegacyMagic  = 0x48535434 // HST4, no marker
	hsMagic        = 0x48535435 // HST5
	hsVoteMax      = 47
	hsPayload      = 4 + 8 + 1 + hsVoteMax
	hsLegacyRecord = hsPayload + 4
	hsEnd          = 0xff
	hsBody         = hsPayload + 1 + 4
	hsMarker       = "\xff\xff\xff"
	hsRecord       = hsBody + 3
	hsFile         = "raft-state.log"
	hsBytes        = 1 << 20
)

// HardStateFile persists a node's term and vote.
type HardStateFile struct {
	path string
	f    *os.File
	off  int64
}

// OpenHardState reads the newest record (zero if none) and opens the file
// for appending.
func OpenHardState(dir string) (*HardStateFile, raft.HardState, error) {
	var hs raft.HardState
	h := &HardStateFile{path: filepath.Join(dir, hsFile)}
	os.Remove(h.path + ".tmp")
	data, err := os.ReadFile(h.path)
	if errors.Is(err, os.ErrNotExist) {
		if err := h.rewrite(hs); err != nil {
			return nil, hs, err
		}
		return h, hs, nil
	}
	if err != nil {
		return nil, hs, err
	}
	legacy := len(data) >= 4 && binary.BigEndian.Uint32(data) == hsLegacyMagic
	hs, h.off, err = scanHS(data, legacy)
	if err != nil {
		return nil, raft.HardState{}, err
	}
	if legacy {
		// Upgrade a verified log atomically. Never mix record formats.
		if err := h.rewrite(hs); err != nil {
			return nil, hs, err
		}
		return h, hs, nil
	}

	f, err := os.OpenFile(h.path, os.O_RDWR, 0)
	if err != nil {
		return nil, hs, err
	}
	if start := h.off - int64(len(hsMarker)); string(data[start:h.off]) != hsMarker {
		// The payload and CRC survived. Seal the same vote before using it.
		_, err = f.WriteAt([]byte(hsMarker), start)
	} else if h.off+hsRecord <= int64(len(data)) && !allZero(data[h.off:h.off+hsRecord]) {
		// Clear a torn payload before reusing the slot. Even if this write
		// tears, the marker stays zero and recovery can repeat the cleanup.
		_, err = f.WriteAt(make([]byte, hsRecord), h.off)
	}
	if err == nil {
		// A process crash may have left even a complete record unsynced.
		err = f.Sync()
	}
	if err != nil {
		f.Close()
		return nil, hs, err
	}
	h.f = f
	return h, hs, nil
}

func scanHS(data []byte, legacy bool) (hs raft.HardState, off int64, err error) {
	corrupt := func(why string) error {
		return &CorruptionError{File: hsFile, Offset: off, Why: why}
	}
	magic, size := uint32(hsMagic), int64(hsRecord)
	if legacy {
		magic, size = hsLegacyMagic, hsLegacyRecord
		// Opening a full HST4 file used to append one empty slot.
		if len(data) == hsBytes+hsLegacyRecord && allZero(data[hsBytes:]) {
			data = data[:hsBytes]
		}
	}
	if len(data) != hsBytes {
		return hs, off, corrupt("bad hard state file size")
	}
	for off+size <= int64(len(data)) {
		rec := data[off : off+size]
		if off > 0 && allZero(rec) {
			break
		}
		r, ok := decodeHS(rec, magic)
		if !ok {
			// In HST4 a checksum ending in zero is indistinguishable from
			// a torn tail. Never roll back a possibly durable term or vote.
			if !legacy && off > 0 && allZero(data[off+hsBody:]) && tornHSBody(rec[:hsBody]) {
				return hs, off, nil
			}
			return hs, off, corrupt("bad hard state record")
		}
		if !legacy && string(rec[hsBody:]) != hsMarker {
			// A cut inside the marker leaves a prefix followed by zeros.
			// Keep the checksummed state even if the entire marker is zero.
			prefix := bytes.TrimRight(rec[hsBody:], "\x00")
			if off == 0 || !bytes.HasPrefix([]byte(hsMarker), prefix) || !allZero(data[off+size:]) {
				return hs, off, corrupt("bad hard state marker")
			}
		}
		hs = r
		off += size
	}
	if !allZero(data[off:]) {
		return hs, off, corrupt("data after the last hard state record")
	}
	return hs, off, nil
}

// tornHSBody checks a possible prefix in an unmarked final slot. Unless
// cleanup has started, surviving checksum bytes must match the payload.
func tornHSBody(body []byte) bool {
	if body[hsBody-1] != 0 {
		return false // the whole checksum was written
	}
	if body[0] == 0 {
		// A second power cut can interrupt zeroing a previously torn slot.
		return true
	}
	var expected [4]byte
	if binary.BigEndian.Uint32(body) != hsMagic {
		binary.BigEndian.PutUint32(expected[:], hsMagic)
		return bytes.HasPrefix(expected[:], bytes.TrimRight(body, "\x00"))
	}
	n := int(body[12])
	if n > hsVoteMax || !allZero(body[13+n:hsPayload]) {
		return false
	}
	if body[hsPayload] != hsEnd {
		return allZero(body[hsPayload:])
	}
	binary.BigEndian.PutUint32(expected[:], crc32.Checksum(body[:hsBody-4], castagnoli))
	return bytes.HasPrefix(expected[:], bytes.TrimRight(body[hsBody-4:], "\x00"))
}

func encodeHS(hs raft.HardState) []byte {
	b := make([]byte, 0, hsRecord)
	b = binary.BigEndian.AppendUint32(b, hsMagic)
	b = binary.BigEndian.AppendUint64(b, hs.Term)
	v := []byte(hs.Vote)
	b = append(b, byte(len(v)))
	b = append(b, v...)
	b = append(b, make([]byte, hsVoteMax-len(v))...)
	b = append(b, hsEnd)
	b = binary.BigEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
	return append(b, hsMarker...)
}

func decodeHS(rec []byte, magic uint32) (raft.HardState, bool) {
	var hs raft.HardState
	crcAt := hsPayload
	if magic == hsMagic {
		if rec[hsPayload] != hsEnd {
			return hs, false
		}
		crcAt++
	}
	if binary.BigEndian.Uint32(rec) != magic ||
		crc32.Checksum(rec[:crcAt], castagnoli) != binary.BigEndian.Uint32(rec[crcAt:]) {
		return hs, false
	}
	n := int(rec[12])
	if n > hsVoteMax {
		return hs, false
	}
	hs.Term = binary.BigEndian.Uint64(rec[4:])
	hs.Vote = string(rec[13 : 13+n])
	return hs, true
}

// Save makes hs durable (always with an fdatasync, whatever config.sync is).
func (h *HardStateFile) Save(hs raft.HardState) error {
	if len(hs.Vote) > hsVoteMax {
		return errors.New("node name too long")
	}
	if h.off+hsRecord > hsBytes {
		return h.rewrite(hs)
	}
	if _, err := h.f.WriteAt(encodeHS(hs), h.off); err != nil {
		return err
	}
	if err := syscall.Fdatasync(int(h.f.Fd())); err != nil {
		return err
	}
	h.off += hsRecord
	return nil
}

func (h *HardStateFile) rewrite(hs raft.HardState) error {
	tmp := h.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if err := reserveSpace(syscall.Fallocate, f, hsBytes); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if _, err := f.WriteAt(encodeHS(hs), 0); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := os.Rename(tmp, h.path); err != nil {
		f.Close()
		return err
	}
	if err := syncDir(filepath.Dir(h.path)); err != nil {
		f.Close()
		return err
	}
	if h.f != nil {
		h.f.Close()
	}
	h.f, h.off = f, hsRecord
	return nil
}

func (h *HardStateFile) Close() {
	if h.f != nil {
		h.f.Close()
	}
}
