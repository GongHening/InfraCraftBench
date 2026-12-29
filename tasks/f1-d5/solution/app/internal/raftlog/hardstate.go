// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package raftlog

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"syscall"

	"kvref/internal/raft"
)

// The hard state (current term and vote) lives in raft-state.log, a
// preallocated file of fixed-size records appended in order:
//
//	magic u32 | term u64 | voteLen u8 | vote [voteMax]byte | crc32c u32
//
// The newest record wins. A record torn by a power loss can only be the last
// one and is followed by zeros; any other damage is corruption. When the file
// is full it is rewritten with a single record (write a new file, then rename).
const (
	hsMagic   = 0x48535434 // "HST4"
	hsVoteMax = 47
	hsRecord  = 4 + 8 + 1 + hsVoteMax + 4
	hsFile    = "raft-state.log"
	hsBytes   = 1 << 20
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
	path := filepath.Join(dir, hsFile)
	os.Remove(path + ".tmp")
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		h := &HardStateFile{path: path}
		if err := h.rewrite(hs); err != nil {
			return nil, hs, err
		}
		return h, hs, nil
	}
	if err != nil {
		return nil, hs, err
	}
	off := int64(0)
	for off+hsRecord <= int64(len(data)) {
		rec := data[off : off+hsRecord]
		if allZero(rec) {
			if !allZero(data[off:]) {
				return nil, hs, &CorruptionError{File: hsFile, Offset: off, Why: "data after the last hard state record"}
			}
			break
		}
		r, ok := decodeHS(rec)
		if !ok {
			if allZero(data[off+hsRecord:]) && tornRecord(rec) {
				break // torn by a power loss: the previous record holds
			}
			return nil, hs, &CorruptionError{File: hsFile, Offset: off, Why: "bad hard state record"}
		}
		hs = r
		off += hsRecord
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, hs, err
	}
	h := &HardStateFile{path: path, f: f, off: off}
	// Zero whatever a torn record left, then make the file durable.
	if _, err := f.WriteAt(make([]byte, hsRecord), off); err != nil {
		return nil, hs, err
	}
	if err := f.Sync(); err != nil {
		return nil, hs, err
	}
	return h, hs, nil
}

// tornRecord: a record whose written prefix is followed by zeros.
func tornRecord(rec []byte) bool {
	i := len(rec)
	for i > 0 && rec[i-1] == 0 {
		i--
	}
	return i < len(rec)
}

func encodeHS(hs raft.HardState) []byte {
	b := make([]byte, 0, hsRecord)
	b = binary.BigEndian.AppendUint32(b, hsMagic)
	b = binary.BigEndian.AppendUint64(b, hs.Term)
	v := []byte(hs.Vote)
	b = append(b, byte(len(v)))
	b = append(b, v...)
	b = append(b, make([]byte, hsVoteMax-len(v))...)
	return binary.BigEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
}

func decodeHS(rec []byte) (raft.HardState, bool) {
	var hs raft.HardState
	if binary.BigEndian.Uint32(rec) != hsMagic ||
		crc32.Checksum(rec[:hsRecord-4], castagnoli) != binary.BigEndian.Uint32(rec[hsRecord-4:]) {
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
