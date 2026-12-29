// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package persist

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"

	"kvref/internal/engine"
)

// replaySegment applies the batches of one segment with LSN > from. It
// returns the end offset of the last good batch, the last LSN seen, and
// whether the segment ended in a torn (unacknowledged) batch.
func replaySegment(path string, last bool, from uint64, eng *engine.Engine) (end int64, lastLSN uint64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		return 0, 0, err
	}
	name := filepath.Base(path)
	corrupt := func(off int64, why string) error {
		return &CorruptionError{File: name, Offset: off, Why: why}
	}
	allZero := func(b []byte) bool {
		for len(b) > 0 {
			n := min(len(b), len(zeros))
			if !bytes.Equal(b[:n], zeros[:n]) {
				return false
			}
			b = b[n:]
		}
		return true
	}
	// tornBatch reports whether the batch at data[off:e], whose trailer is not
	// valid, is what a write cut short by a power loss leaves in the newest
	// segment. A power loss keeps a prefix of what was written and the rest of
	// the segment is zero, so either the cut fell before the trailer (nothing
	// from the trailer on is set) or inside it (the trailer starts like the
	// one this batch was written with and ends in zeros). In the second case
	// header and body were written whole, so the body must check out. Any
	// other trailer, or any byte after the batch, is damage to a batch that
	// may have been acknowledged.
	tornBatch := func(off, e int64) bool {
		if allZero(data[e-trailerBytes:]) {
			return true
		}
		if crc32.Checksum(data[off+headerBytes:e-trailerBytes], castagnoli) != binary.BigEndian.Uint32(data[off+20:]) {
			return false
		}
		var want [trailerBytes]byte
		binary.BigEndian.PutUint32(want[:], commitMagic)
		binary.BigEndian.PutUint32(want[4:], crc32.Checksum(data[off:e-trailerBytes], castagnoli))
		t := data[e-trailerBytes : e]
		i := 0
		for i < trailerBytes && t[i] == want[i] {
			i++
		}
		return allZero(t[i:]) && allZero(data[e:])
	}
	off := int64(0)
	for {
		if off+headerBytes > int64(len(data)) {
			if allZero(data[off:]) {
				return off, lastLSN, nil
			}
			if last {
				return off, lastLSN, nil // torn inside a header at the very end
			}
			return 0, 0, corrupt(off, "truncated batch header")
		}
		h := data[off : off+headerBytes]
		if allZero(h) {
			if !allZero(data[off:]) && !last {
				return 0, 0, corrupt(off, "data after the end of the log")
			}
			return off, lastLSN, nil
		}
		hdrOK := binary.BigEndian.Uint32(h) == batchMagic &&
			crc32.Checksum(h[:24], castagnoli) == binary.BigEndian.Uint32(h[24:])
		if !hdrOK {
			if last && allZero(data[off+headerBytes:]) {
				return off, lastLSN, nil // header torn by a power loss
			}
			return 0, 0, corrupt(off, "bad batch header")
		}
		count := binary.BigEndian.Uint32(h[4:])
		first := binary.BigEndian.Uint64(h[8:])
		bodyLen := int64(binary.BigEndian.Uint32(h[16:]))
		e := off + headerBytes + bodyLen + trailerBytes
		if e > int64(len(data)) {
			if last && allZero(data[min(e-trailerBytes, int64(len(data))):]) {
				return off, lastLSN, nil
			}
			return 0, 0, corrupt(off, "batch extends past the end of the segment")
		}
		t := data[e-trailerBytes : e]
		committed := binary.BigEndian.Uint32(t) == commitMagic &&
			crc32.Checksum(data[off:e-trailerBytes], castagnoli) == binary.BigEndian.Uint32(t[4:])
		if !committed {
			if last && tornBatch(off, e) {
				return off, lastLSN, nil // torn before the commit trailer: never acknowledged
			}
			return 0, 0, corrupt(off, "batch checksum mismatch")
		}
		body := data[off+headerBytes : e-trailerBytes]
		if crc32.Checksum(body, castagnoli) != binary.BigEndian.Uint32(h[20:]) {
			return 0, 0, corrupt(off, "batch body checksum mismatch")
		}
		lsn := first
		for i := uint32(0); i < count; i++ {
			m, rest, ok := decodeRecord(body)
			if !ok {
				return 0, 0, corrupt(off, "bad record in batch")
			}
			body = rest
			if lsn > from {
				eng.Load(&m, lsn)
			}
			lastLSN = lsn
			lsn++
		}
		if len(body) != 0 {
			return 0, 0, corrupt(off, "trailing bytes in batch")
		}
		off = e
	}
}

var zeros = make([]byte, 64<<10)

// recover rebuilds the engine from the newest snapshot and the WAL. It
// removes temporary files, and zeroes a torn tail so later batches append
// cleanly.
func recoverState(dir string, eng *engine.Engine) (w *WAL, snapLSN uint64, err error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, 0, err
	}
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".tmp") {
			os.Remove(filepath.Join(dir, e.Name()))
		}
	}
	snaps, err := listSnapshots(dir)
	if err != nil {
		return nil, 0, err
	}
	if len(snaps) > 0 {
		s := snaps[len(snaps)-1]
		if snapLSN, err = loadSnapshot(s.path, eng); err != nil {
			return nil, 0, err
		}
		for _, old := range snaps[:len(snaps)-1] {
			os.Remove(old.path)
		}
	}
	segs, err := listSegments(dir)
	if err != nil {
		return nil, 0, err
	}
	w = &WAL{dir: dir}
	last := snapLSN
	for i := range segs {
		isLast := i == len(segs)-1
		end, l, err := replaySegment(segs[i].path, isLast, snapLSN, eng)
		if err != nil {
			return nil, 0, err
		}
		if l > last {
			last = l
		}
		segs[i].lastLSN = l
		if isLast {
			f, err := os.OpenFile(segs[i].path, os.O_RDWR, 0)
			if err != nil {
				return nil, 0, err
			}
			st, _ := f.Stat()
			if st.Size() < SegmentBytes {
				if err := f.Truncate(SegmentBytes); err != nil {
					f.Close()
					return nil, 0, err
				}
			}
			// Zero whatever a torn batch left after the last good one.
			for o := end; o < SegmentBytes; o += int64(len(zeros)) {
				n := min(int64(len(zeros)), SegmentBytes-o)
				buf := make([]byte, n)
				if _, err := f.ReadAt(buf, o); err != nil && err != io.EOF {
					break
				}
				if bytes.Equal(buf, zeros[:n]) && o > end+int64(maxBatchBody)+headerBytes+trailerBytes {
					break
				}
				if !bytes.Equal(buf, zeros[:n]) {
					f.WriteAt(zeros[:n], o)
				}
			}
			// The zeros, and whatever the replay read that a SIGKILL left in
			// the page cache, must be on disk before the log serves writes: a
			// later power loss keeps only a prefix of what is unsynced, which
			// could cut through them.
			if err := syncFile(f); err != nil {
				f.Close()
				return nil, 0, err
			}
			w.seg, w.segFirst, w.segOff = f, segs[i].first, end
		}
	}
	eng.SortTombQueue()
	w.segments = segs
	w.nextLSN = last + 1
	w.durable.Store(last)
	w.appended.Store(last)
	w.walBytes.Store(int64(len(segs)) * SegmentBytes)
	return w, snapLSN, nil
}
