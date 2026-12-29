// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package raftlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"kvref/internal/raft"
)

var zeros = make([]byte, 64<<10)

func allZero(b []byte) bool {
	for len(b) > 0 {
		n := min(len(b), len(zeros))
		if !bytes.Equal(b[:n], zeros[:n]) {
			return false
		}
		b = b[n:]
	}
	return true
}

// recover rebuilds the index of the current log from the segments, accepts
// a torn tail in the newest one (zeroing it so later batches append
// cleanly), and makes everything it read durable: the process may have
// crashed before data it wrote reached the disk.
func (l *Log) recover() error {
	if err := os.MkdirAll(l.dir, 0o755); err != nil {
		return err
	}
	ents, err := os.ReadDir(l.dir)
	if err != nil {
		return err
	}
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), "log-") && strings.HasSuffix(e.Name(), ".tmp") {
			os.Remove(filepath.Join(l.dir, e.Name()))
		}
	}
	for _, e := range ents {
		var seq uint64
		if n, _ := fmt.Sscanf(e.Name(), "log-%020d.seg", &seq); n == 1 && filepath.Ext(e.Name()) == ".seg" {
			l.segs = append(l.segs, &segment{path: filepath.Join(l.dir, e.Name()), seq: seq})
		}
	}
	sort.Slice(l.segs, func(i, j int) bool { return l.segs[i].seq < l.segs[j].seq })
	for i, s := range l.segs {
		last := i == len(l.segs)-1
		f, err := os.OpenFile(s.path, os.O_RDWR, 0)
		if err != nil {
			return err
		}
		s.f = f
		end, err := l.replay(s, last)
		if err != nil {
			return err
		}
		if st, err := f.Stat(); err == nil && st.Size() < SegmentBytes {
			if err := f.Truncate(SegmentBytes); err != nil {
				return err
			}
		}
		if last {
			if err := zeroFrom(f, end); err != nil {
				return err
			}
			l.cur, l.curOff = s, end
		}
		if err := f.Sync(); err != nil {
			return err
		}
		l.nextSeq = s.seq + 1
	}
	l.bytes.Store(int64(len(l.segs)) * SegmentBytes)
	return nil
}

// replay applies the batches of one segment to the index and returns the
// offset after the last good batch.
func (l *Log) replay(s *segment, last bool) (int64, error) {
	data, err := io.ReadAll(s.f)
	if err != nil {
		return 0, err
	}
	name := filepath.Base(s.path)
	corrupt := func(off int64, why string) error {
		return &CorruptionError{File: name, Offset: off, Why: why}
	}
	off := int64(0)
	for {
		rest := data[off:]
		if len(rest) < headerBytes || allZero(rest[:headerBytes]) {
			if allZero(rest) {
				return off, nil
			}
			if last && len(rest) < headerBytes {
				return off, nil // torn inside a header at the very end
			}
			return 0, corrupt(off, "data after the end of the log")
		}
		h, ok := parseHeader(rest)
		if !ok {
			if last && allZero(rest[headerBytes:]) {
				return off, nil // header torn by a power loss
			}
			return 0, corrupt(off, "bad batch header")
		}
		size := int64(headerBytes) + int64(h.bodyLen) + trailerBytes
		if size > int64(len(rest)) {
			if last && allZero(rest[min(int64(len(rest)), size-trailerBytes):]) {
				return off, nil
			}
			return 0, corrupt(off, "batch extends past the end of the segment")
		}
		b := rest[:size]
		t := b[size-trailerBytes:]
		sum := crc32.Checksum(b[:size-trailerBytes], castagnoli)
		if binary.BigEndian.Uint32(t) != commitMagic || binary.BigEndian.Uint32(t[4:]) != sum {
			if last && tornTrailer(t, sum) && allZero(rest[size:]) {
				return off, nil // torn before the batch was complete: never reported durable
			}
			return 0, corrupt(off, "batch checksum mismatch")
		}
		terms, err := batchTerms(b, h)
		if err != nil {
			return 0, corrupt(off, err.Error())
		}
		if h.kind == kindReset {
			l.resetTo(h.first-1, h.term)
			l.runs = nil
		} else if len(terms) > 0 {
			if len(l.locs) > 0 && h.first > l.last+1 {
				return 0, corrupt(off, "gap in the log")
			}
			l.addLoc(loc{seg: s, off: off, size: int(size), first: h.first, n: len(terms)})
			k := sort.Search(len(l.runs), func(k int) bool { return l.runs[k].Start >= h.first })
			l.runs = l.runs[:k]
			for i, t := range terms {
				if n := len(l.runs); n == 0 || l.runs[n-1].Term != t {
					l.runs = append(l.runs, raft.TermRun{Start: h.first + uint64(i), Term: t})
				}
			}
			s.maxIndex = max(s.maxIndex, l.last)
		}
		l.commit = max(l.commit, h.commit)
		off += size
	}
}

// batchTerms checks a complete batch and returns the terms of its entries
// (without copying their data: recovery only needs the shape of the log).
func batchTerms(b []byte, h header) ([]uint64, error) {
	body := b[headerBytes : headerBytes+int(h.bodyLen)]
	if crc32.Checksum(body, castagnoli) != h.bodyCRC {
		return nil, errors.New("batch body checksum mismatch")
	}
	if h.kind == kindReset {
		return nil, nil
	}
	terms := make([]uint64, 0, h.count)
	for i := uint32(0); i < h.count; i++ {
		if len(body) < entryHeader {
			return nil, errors.New("bad entry in batch")
		}
		n := int(binary.BigEndian.Uint32(body[9:]))
		if len(body) < entryHeader+n {
			return nil, errors.New("bad entry in batch")
		}
		terms = append(terms, binary.BigEndian.Uint64(body))
		body = body[entryHeader+n:]
	}
	if len(body) != 0 {
		return nil, errors.New("trailing bytes in batch")
	}
	return terms, nil
}

// tornTrailer reports whether a trailer is a prefix of the expected one
// followed by zeros (a write torn inside the batch or its trailer).
func tornTrailer(t []byte, sum uint32) bool {
	var want [trailerBytes]byte
	binary.BigEndian.PutUint32(want[:], commitMagic)
	binary.BigEndian.PutUint32(want[4:], sum)
	i := 0
	for i < trailerBytes && t[i] == want[i] {
		i++
	}
	return allZero(t[i:])
}

func zeroFrom(f *os.File, from int64) error {
	buf := make([]byte, len(zeros))
	for o := from; o < SegmentBytes; o += int64(len(zeros)) {
		n := min(int64(len(zeros)), SegmentBytes-o)
		if _, err := f.ReadAt(buf[:n], o); err != nil && err != io.EOF {
			return err
		}
		if !bytes.Equal(buf[:n], zeros[:n]) {
			if _, err := f.WriteAt(zeros[:n], o); err != nil {
				return err
			}
		} else if o > from+maxBatchBody+(4<<20) {
			break
		}
	}
	return nil
}

// Term returns the term of entry i of the recovered log, if known.
func (l *Log) Term(i uint64) (uint64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if i == l.base && l.baseKnown {
		return l.baseTerm, true
	}
	if len(l.locs) == 0 || i < l.locs[0].first || i > l.last {
		return 0, false
	}
	k := sort.Search(len(l.runs), func(k int) bool { return l.runs[k].Start > i }) - 1
	if k < 0 {
		return 0, false
	}
	return l.runs[k].Term, true
}
