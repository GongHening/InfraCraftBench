// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package persist

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"syscall"

	"kvref/internal/engine"
)

// Snapshot file snap-<S>.dat, where S is the LSN up to which the snapshot is
// complete (every mutation <= S is reflected; later ones may be too, which
// replaying the WAL after S makes harmless: they are durable in the WAL before
// the file gets this name):
//
//	"KVSNAP01" | S u64 | entries (len u32 | record) ... | 0xFFFFFFFF | count u64 | crc32c u32 (of everything before) | "SNAPEND1"
const (
	snapMagic    = "KVSNAP01"
	snapEnd      = "SNAPEND1"
	endOfEntries = 0xFFFFFFFF
)

func snapName(s uint64) string { return fmt.Sprintf("snap-%020d.dat", s) }

// snapStep is how much of a snapshot is written before it is synced. The log's fdatasync shares the file system journal
// with this file, so it waits for whatever snapshot data is dirty. With steps of 32 MiB PUT p99 under WL-F1-A reaches
// 60 ms on a slow volume; with 1 MiB it stays at 2-4 ms (REQ-F1-SNP-002).
const snapStep = 1 << 20

// writeSnapshot writes the engine state as snapshot s, a part of the keys at a time, and returns once the file is
// durable under its final name. Of a snapshot that the volume has no room for, nothing stays (REQ-F1-SNP-006).
//
// The snapshot also shows writes that were applied while it was written. settle makes the log durable up to the last of
// them before the snapshot counts. Otherwise a power loss could bring back a write without an earlier one, such as a
// key without the DELETE that had made room for it.
func writeSnapshot(dir string, eng *engine.Engine, s uint64, settle func()) (err error) {
	tmp := filepath.Join(dir, fmt.Sprintf("snap-%020d.tmp", s))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			f.Close()
			os.Remove(tmp)
		}
	}()
	var (
		buf   = make([]byte, 0, 2*snapStep) // encoded, not written yet
		crc   uint32                        // of what is written
		count uint64
	)
	write := func() error {
		_, err := f.Write(buf)
		crc = crc32.Update(crc, castagnoli, buf)
		buf = buf[:0]
		return err
	}
	encode := func(m *engine.Mutation) {
		at := len(buf)
		buf = encodeRecord(append(buf, 0, 0, 0, 0), m)
		binary.BigEndian.PutUint32(buf[at:], uint32(len(buf)-at-4))
		count++
	}
	buf = append(buf, snapMagic...)
	buf = binary.BigEndian.AppendUint64(buf, s)
	for after, done := "", false; !done; {
		after, done = eng.SnapshotChunk(after, encode)
		if len(buf) < snapStep {
			continue
		}
		if err := write(); err != nil {
			return err
		}
		if err := syscall.Fdatasync(int(f.Fd())); err != nil {
			return err
		}
	}
	buf = binary.BigEndian.AppendUint32(buf, endOfEntries)
	buf = binary.BigEndian.AppendUint64(buf, count)
	if err := write(); err != nil {
		return err
	}
	buf = binary.BigEndian.AppendUint32(buf, crc)
	buf = append(buf, snapEnd...)
	if err := write(); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	settle()
	if err := os.Rename(tmp, filepath.Join(dir, snapName(s))); err != nil {
		return err
	}
	return syncDir(dir)
}

type snapFile struct {
	path string
	s    uint64
}

func listSnapshots(dir string) ([]snapFile, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []snapFile
	for _, e := range ents {
		var s uint64
		if n, _ := fmt.Sscanf(e.Name(), "snap-%020d.dat", &s); n == 1 && filepath.Ext(e.Name()) == ".dat" {
			out = append(out, snapFile{filepath.Join(dir, e.Name()), s})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].s < out[j].s })
	return out, nil
}

// loadSnapshot streams one snapshot into the engine and verifies it. A
// damaged snapshot is corruption: the caller refuses to start.
func loadSnapshot(path string, eng *engine.Engine) (uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	crc := crc32.New(castagnoli)
	r := bufio.NewReaderSize(f, 1<<20)
	off := int64(0)
	bad := func(why string) error {
		return &CorruptionError{File: filepath.Base(path), Offset: off, Why: why}
	}
	read := func(b []byte) error {
		if _, err := io.ReadFull(r, b); err != nil {
			return bad("truncated snapshot")
		}
		crc.Write(b)
		off += int64(len(b))
		return nil
	}
	var hdr [16]byte
	if err := read(hdr[:]); err != nil || string(hdr[:8]) != snapMagic {
		return 0, bad("bad snapshot header")
	}
	s := binary.BigEndian.Uint64(hdr[8:])
	var n uint64
	var lb [4]byte
	buf := make([]byte, 0, 64<<10)
	for {
		if err := read(lb[:]); err != nil {
			return 0, err
		}
		l := binary.BigEndian.Uint32(lb[:])
		if l == endOfEntries {
			break
		}
		if l > 2<<20 {
			return 0, bad("snapshot entry too large")
		}
		if cap(buf) < int(l) {
			buf = make([]byte, l)
		}
		buf = buf[:l]
		if err := read(buf); err != nil {
			return 0, err
		}
		m, rest, ok := decodeRecord(buf)
		if !ok || len(rest) != 0 {
			return 0, bad("bad snapshot entry")
		}
		load(eng, &m, 0)
		n++
	}
	var cnt [8]byte
	if err := read(cnt[:]); err != nil {
		return 0, err
	}
	sum := crc.Sum32()
	var tail [12]byte
	if _, err := io.ReadFull(r, tail[:]); err != nil {
		return 0, bad("truncated snapshot trailer")
	}
	if binary.BigEndian.Uint64(cnt[:]) != n || binary.BigEndian.Uint32(tail[:]) != sum || string(tail[4:]) != snapEnd {
		return 0, bad("snapshot checksum mismatch")
	}
	if _, err := r.ReadByte(); err != io.EOF {
		return 0, bad("data after the snapshot trailer")
	}
	return s, nil
}
