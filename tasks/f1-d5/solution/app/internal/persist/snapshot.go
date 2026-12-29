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
// replaying the WAL after S makes harmless):
//
//	"KVSNAP01" | S u64 | entries (len u32 | record) ... | 0xFFFFFFFF | count u64 | crc32c u32 (of everything before) | "SNAPEND1"
const (
	snapMagic    = "KVSNAP01"
	snapEnd      = "SNAPEND1"
	endOfEntries = 0xFFFFFFFF
)

func snapName(s uint64) string { return fmt.Sprintf("snap-%020d.dat", s) }

// writeSnapshot writes the engine state with chunked iteration and returns
// once the file is durable under its final name.
func writeSnapshot(dir string, eng *engine.Engine, s uint64) (string, error) {
	tmp := filepath.Join(dir, fmt.Sprintf("snap-%020d.tmp", s))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return "", err
	}
	ok := false
	defer func() {
		if !ok {
			f.Close()
			os.Remove(tmp)
		}
	}()
	crc := crc32.New(castagnoli)
	bw := bufio.NewWriterSize(io.MultiWriter(f, crc), 1<<20)
	var hdr [16]byte
	copy(hdr[:], snapMagic)
	binary.BigEndian.PutUint64(hdr[8:], s)
	bw.Write(hdr[:])
	var count uint64
	var rec []byte
	after, first := "", true
	written, synced := int64(0), int64(0)
	for {
		chunk, last, done := eng.SnapshotChunk(after, first, 1024)
		first = false
		for i := range chunk {
			rec = encodeRecord(rec[:0], &chunk[i])
			var l [4]byte
			binary.BigEndian.PutUint32(l[:], uint32(len(rec)))
			bw.Write(l[:])
			if _, err := bw.Write(rec); err != nil {
				return "", err
			}
			count++
			written += int64(4 + len(rec))
			// Sync every 1 MiB: the log's fdatasync shares the file system
			// journal with this file, so it waits for whatever snapshot data is
			// dirty. With 32 MiB steps PUT p99 under WL-F1-A reached 60 ms on
			// the pilot host; with 1 MiB it stays at 2-4 ms (REQ-F1-SNP-002).
			if written-synced >= 1<<20 {
				if err := bw.Flush(); err != nil {
					return "", err
				}
				if err := syscall.Fdatasync(int(f.Fd())); err != nil {
					return "", err
				}
				synced = written
			}
		}
		if done || len(chunk) == 0 {
			break
		}
		after = last
	}
	var c [12]byte
	binary.BigEndian.PutUint32(c[:], endOfEntries)
	binary.BigEndian.PutUint64(c[4:], count)
	bw.Write(c[:])
	if err := bw.Flush(); err != nil {
		return "", err
	}
	var tail [12]byte
	binary.BigEndian.PutUint32(tail[:], crc.Sum32())
	copy(tail[4:], snapEnd)
	if _, err := f.Write(tail[:]); err != nil {
		return "", err
	}
	if err := f.Sync(); err != nil {
		return "", err
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	final := filepath.Join(dir, snapName(s))
	if err := os.Rename(tmp, final); err != nil {
		return "", err
	}
	ok = true
	return final, syncDir(dir)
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
		eng.Load(&m, 0)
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
