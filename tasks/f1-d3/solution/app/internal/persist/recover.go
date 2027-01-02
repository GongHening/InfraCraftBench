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

// load applies a decoded record to the engine. The record's value is in the buffer it was read into, which is used
// again: the engine copies the values it owns, and the others are copied here.
func load(eng *engine.Engine, m *engine.Mutation, lsn uint64) {
	if !eng.Owns(len(m.Value)) {
		m.Value = bytes.Clone(m.Value)
	}
	eng.Load(m, lsn)
}

// replayed is what the replay of a segment has found.
type replayed struct {
	end     int64  // where the last good batch ends
	lastLSN uint64 // 0 if the segment holds none
	bytes   int64  // of the records applied, as Store.Append counts them
}

// replaySegment applies the batches of a segment, given its name and content, with LSN > from. Only the newest
// segment (last) may end in a batch that a power loss has torn.
func replaySegment(name string, data []byte, last bool, from uint64, eng *engine.Engine) (r replayed, err error) {
	corrupt := func(why string) (replayed, error) {
		return r, &CorruptionError{File: name, Offset: r.end, Why: why}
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
		binary.BigEndian.PutUint32(want[:], crc32.Checksum(data[off:e-trailerBytes], castagnoli))
		binary.BigEndian.PutUint32(want[4:], commitMagic)
		t := data[e-trailerBytes : e]
		i := 0
		for i < trailerBytes && t[i] == want[i] {
			i++
		}
		return allZero(t[i:]) && allZero(data[e:])
	}
	for {
		off := r.end
		if off+headerBytes > int64(len(data)) {
			if last || allZero(data[off:]) { // torn inside a header at the very end, or nothing is there
				return r, nil
			}
			return corrupt("truncated batch header")
		}
		h := data[off : off+headerBytes]
		if allZero(h) {
			if !last && !allZero(data[off:]) {
				return corrupt("data after the end of the log")
			}
			return r, nil
		}
		hdrOK := binary.BigEndian.Uint32(h) == batchMagic &&
			crc32.Checksum(h[:24], castagnoli) == binary.BigEndian.Uint32(h[24:])
		if !hdrOK {
			if last && allZero(data[off+headerBytes:]) {
				return r, nil // header torn by a power loss
			}
			return corrupt("bad batch header")
		}
		count := binary.BigEndian.Uint32(h[4:])
		first := binary.BigEndian.Uint64(h[8:])
		bodyLen := int64(binary.BigEndian.Uint32(h[16:]))
		e := off + headerBytes + bodyLen + trailerBytes
		if e > int64(len(data)) {
			if last && allZero(data[min(e-trailerBytes, int64(len(data))):]) {
				return r, nil
			}
			return corrupt("batch extends past the end of the segment")
		}
		t := data[e-trailerBytes : e]
		committed := binary.BigEndian.Uint32(t[4:]) == commitMagic &&
			crc32.Checksum(data[off:e-trailerBytes], castagnoli) == binary.BigEndian.Uint32(t)
		if !committed {
			if last && tornBatch(off, e) {
				return r, nil // torn before the commit trailer: never acknowledged
			}
			return corrupt("batch checksum mismatch")
		}
		body := data[off+headerBytes : e-trailerBytes]
		if crc32.Checksum(body, castagnoli) != binary.BigEndian.Uint32(h[20:]) {
			return corrupt("batch body checksum mismatch")
		}
		lsn := first
		for i := uint32(0); i < count; i++ {
			m, rest, ok := decodeRecord(body)
			if !ok {
				return corrupt("bad record in batch")
			}
			body = rest
			if lsn > from {
				r.bytes += int64(recordSize(&m))
				load(eng, &m, lsn)
			}
			r.lastLSN = lsn
			lsn++
		}
		if len(body) != 0 {
			return corrupt("trailing bytes in batch")
		}
		r.end = e
	}
}

// readFile reads the file at path into buf, or into new memory if buf is too small.
func readFile(path string, buf []byte) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if int64(cap(buf)) < st.Size() {
		buf = make([]byte, st.Size())
	}
	buf = buf[:st.Size()]
	_, err = io.ReadFull(f, buf)
	return buf, err
}

// recoverState rebuilds the engine from the newest snapshot and the log, and opens the log for more. logged is the
// size of the records behind the snapshot. It removes what the crash has left half done, in an order in which a
// second crash, at any moment, leaves a directory that recovers to the same state (REQ-F1-REC-005).
func recoverState(dir string, eng *engine.Engine) (w *WAL, snapLSN uint64, logged int64, err error) {
	fail := func(err error) (*WAL, uint64, int64, error) { return nil, 0, 0, err }
	ents, err := os.ReadDir(dir)
	if err != nil {
		return fail(err)
	}
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".tmp") {
			os.Remove(filepath.Join(dir, e.Name()))
		}
	}
	// A SIGKILL can come between the rename of a snapshot and the sync of the directory: the new name must be on
	// disk before the older snapshot and the log behind it go.
	if err := syncDir(dir); err != nil {
		return fail(err)
	}
	snaps, err := listSnapshots(dir)
	if err != nil {
		return fail(err)
	}
	if len(snaps) > 0 {
		newest := snaps[len(snaps)-1]
		if snapLSN, err = loadSnapshot(newest.path, eng); err != nil {
			return fail(err)
		}
		for _, old := range snaps[:len(snaps)-1] {
			os.Remove(old.path)
		}
	}
	segs, err := listSegments(dir)
	if err != nil {
		return fail(err)
	}
	w = &WAL{dir: dir, segments: segs}
	lastLSN := snapLSN
	var data []byte
	for i := range segs {
		s := &segs[i]
		if data, err = readFile(s.path, data); err != nil {
			return fail(err)
		}
		last := i == len(segs)-1
		r, err := replaySegment(filepath.Base(s.path), data, last, snapLSN, eng)
		if err != nil {
			return fail(err)
		}
		s.lastLSN = r.lastLSN
		lastLSN = max(lastLSN, r.lastLSN)
		logged += r.bytes
		if last {
			if err := w.reopen(s.path, r.end, data); err != nil {
				return fail(err)
			}
		}
	}
	eng.FinishRecovery()
	w.nextLSN = lastLSN + 1
	w.durable.Store(lastLSN)
	w.appended.Store(lastLSN)
	w.walBytes.Store(int64(len(segs)) * SegmentBytes)
	w.DropBefore(snapLSN) // the crash may have come between a snapshot and the truncation of the log
	return w, snapLSN, logged, nil
}

// reopen makes the newest segment, whose content is data and whose last good batch ends at end, the one the log
// writes to.
//
// What a torn batch has left behind end must go before the next batch is written there. It is cut off in one step: if
// zeros were written over it, a power loss could tear that write too, and leave half a header that the next recovery
// takes for damage. Until its space is reserved again the segment is shorter than SegmentBytes, so a crash in between
// is seen. If the volume refuses the space, the segment takes no more batches, and the log goes on in the next one.
func (w *WAL) reopen(path string, end int64, data []byte) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	w.seg, w.segOff = f, end
	if int64(len(data)) < SegmentBytes || !allZero(data[end:]) {
		if err := f.Truncate(end); err != nil {
			f.Close()
			return err
		}
		preallocMu.Lock()
		err := reserveSpace(fallocate, f, end)
		preallocMu.Unlock()
		if err != nil {
			w.segOff = SegmentBytes
		}
	}
	// What the replay has read may be in the page cache only (a SIGKILL leaves it there). It must be on disk before
	// the log takes writes: a later power loss keeps no more than a prefix of what is unsynced.
	if err := syncFile(f); err != nil {
		f.Close()
		return err
	}
	return nil
}
