// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"syscall"

	"kvref/internal/engine"
	"kvref/internal/raftlog"
)

// Snapshot file snap-<index>.dat: the state machine exactly as of log entry
// index (a consistent copy, taken while writes go on):
//
//	"KVSNAP05" | index u64 | term u64 | clock i64 | quota epoch u64 | quota limit i64 | voters (n u32, then len u16 | name)
//	| sessions (n u32, then id u64 | last i64 | highest u64 | n u32 | (seq u64 | result u8 | version u64)*)
//	| entries (len u32 | record)* | 0xFFFFFFFF | count u64 | crc32c u32 (of everything before) | "SNAPEND4"
//
// A record is kind u8 | keyLen u32 | key | valLen u32 | value | version u64 | expireAt i64 | tombAt i64,
// as in the single-node snapshot. Snapshots received from the leader are
// written as recv-<index>.tmp and renamed once complete and verified.
const (
	snapMagic    = "KVSNAP05"
	oldSnapMagic = "KVSNAP04"
	snapEnd      = "SNAPEND4"
	endOfEntries = 0xFFFFFFFF
	snapSyncStep = 1 << 20
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type snapMeta struct {
	Index, Term uint64
	Clock       int64
	Voters      []string
	QuotaEpoch  uint64
	QuotaLimit  int64
	HasQuota    bool
}

func snapName(index uint64) string { return fmt.Sprintf("snap-%020d.dat", index) }

type snapFile struct {
	path  string
	index uint64
}

func listSnapshots(dir string) ([]snapFile, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []snapFile
	for _, e := range ents {
		var i uint64
		if n, _ := fmt.Sscanf(e.Name(), "snap-%020d.dat", &i); n == 1 && filepath.Ext(e.Name()) == ".dat" {
			out = append(out, snapFile{filepath.Join(dir, e.Name()), i})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].index < out[j].index })
	return out, nil
}

func encodeRecord(b []byte, m *engine.Mutation) []byte {
	b = append(b, m.Kind)
	b = binary.BigEndian.AppendUint32(b, uint32(len(m.Key)))
	b = append(b, m.Key...)
	b = binary.BigEndian.AppendUint32(b, uint32(len(m.Value)))
	b = append(b, m.Value...)
	b = binary.BigEndian.AppendUint64(b, m.Version)
	b = binary.BigEndian.AppendUint64(b, uint64(m.ExpireAt))
	return binary.BigEndian.AppendUint64(b, uint64(m.TombAt))
}

// decodeRecord parses one record; the value is copied only if keep is set.
func decodeRecord(b []byte, keep bool) (engine.Mutation, bool) {
	var m engine.Mutation
	if len(b) < 5 {
		return m, false
	}
	m.Kind = b[0]
	kl := int(binary.BigEndian.Uint32(b[1:]))
	b = b[5:]
	if len(b) < kl+4 {
		return m, false
	}
	m.Key = string(b[:kl])
	vl := int(binary.BigEndian.Uint32(b[kl:]))
	b = b[kl+4:]
	if len(b) != vl+24 {
		return m, false
	}
	if m.Kind == engine.MutPut && keep {
		m.Value = append([]byte{}, b[:vl]...)
	}
	b = b[vl:]
	m.Version = binary.BigEndian.Uint64(b)
	m.ExpireAt = int64(binary.BigEndian.Uint64(b[8:]))
	m.TombAt = int64(binary.BigEndian.Uint64(b[16:]))
	return m, m.Kind == engine.MutPut || m.Kind == engine.MutDel
}

// snapWriter writes a snapshot file, syncing as it goes: the log's
// fdatasync shares the file system journal with this file, so dirty
// snapshot data would stall it (see the single-node snapshot).
type snapWriter struct {
	f       *os.File
	bw      *bufio.Writer
	crc     hashWriter
	written int64
	synced  int64
	err     error
}

type hashWriter struct{ sum uint32 }

func (h *hashWriter) Write(p []byte) (int, error) {
	h.sum = crc32.Update(h.sum, castagnoli, p)
	return len(p), nil
}

func (w *snapWriter) write(b []byte) {
	if w.err != nil {
		return
	}
	w.crc.Write(b)
	if _, err := w.bw.Write(b); err != nil {
		w.err = err
		return
	}
	w.written += int64(len(b))
	if w.written-w.synced >= snapSyncStep {
		if w.err = w.bw.Flush(); w.err == nil {
			w.err = syscall.Fdatasync(int(w.f.Fd()))
		}
		w.synced = w.written
	}
}

type snapshotCursor interface {
	Next(int) ([]engine.Mutation, bool)
	Valid() bool
}

// writeSnapshot writes meta, the session table and the engine entries read
// from cur, and returns once the file is durable under its final name.
func writeSnapshot(dir string, meta snapMeta, sess *sessions, cur snapshotCursor,
	publish func(tmp, final string) error) (string, int64, error) {
	tmp := filepath.Join(dir, fmt.Sprintf("snap-%020d.tmp", meta.Index))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return "", 0, err
	}
	ok := false
	defer func() {
		if !ok {
			f.Close()
			os.Remove(tmp)
		}
	}()
	w := &snapWriter{f: f, bw: bufio.NewWriterSize(f, 1<<20)}
	var b []byte
	b = append(b, snapMagic...)
	b = binary.BigEndian.AppendUint64(b, meta.Index)
	b = binary.BigEndian.AppendUint64(b, meta.Term)
	b = binary.BigEndian.AppendUint64(b, uint64(meta.Clock))
	b = binary.BigEndian.AppendUint64(b, meta.QuotaEpoch)
	b = binary.BigEndian.AppendUint64(b, uint64(meta.QuotaLimit))
	b = binary.BigEndian.AppendUint32(b, uint32(len(meta.Voters)))
	for _, v := range meta.Voters {
		b = binary.BigEndian.AppendUint16(b, uint16(len(v)))
		b = append(b, v...)
	}
	b = binary.BigEndian.AppendUint64(b, uint64(sess.swept))
	b = binary.BigEndian.AppendUint32(b, uint32(len(sess.m)))
	w.write(b)
	ids := make([]uint64, 0, len(sess.m))
	for id := range sess.m {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		s := sess.m[id]
		b = b[:0]
		b = binary.BigEndian.AppendUint64(b, id)
		b = binary.BigEndian.AppendUint64(b, uint64(s.last))
		b = binary.BigEndian.AppendUint64(b, s.highest)
		b = binary.BigEndian.AppendUint32(b, uint32(len(s.results)))
		for _, r := range s.results {
			b = binary.BigEndian.AppendUint64(b, r.seq)
			b = append(b, byte(r.res))
			b = binary.BigEndian.AppendUint64(b, r.version)
		}
		w.write(b)
	}
	var count uint64
	for {
		chunk, done := cur.Next(1024)
		if !cur.Valid() {
			return "", 0, ErrSnapshotBusy
		}
		for i := range chunk {
			b = encodeRecord(append(b[:0], 0, 0, 0, 0), &chunk[i])
			binary.BigEndian.PutUint32(b, uint32(len(b)-4))
			w.write(b)
			count++
		}
		if w.err != nil {
			return "", 0, w.err
		}
		if done {
			break
		}
	}
	b = binary.BigEndian.AppendUint32(b[:0], endOfEntries)
	b = binary.BigEndian.AppendUint64(b, count)
	w.write(b)
	if w.err == nil {
		w.err = w.bw.Flush()
	}
	if w.err != nil {
		return "", 0, w.err
	}
	var tail [12]byte
	binary.BigEndian.PutUint32(tail[:], w.crc.sum)
	copy(tail[4:], snapEnd)
	if _, err := f.Write(tail[:]); err != nil {
		return "", 0, err
	}
	if err := f.Sync(); err != nil {
		return "", 0, err
	}
	if err := f.Close(); err != nil {
		return "", 0, err
	}
	final := filepath.Join(dir, snapName(meta.Index))
	if err := publish(tmp, final); err != nil {
		return "", 0, err
	}
	ok = true
	return final, w.written + 12, nil
}

func renameSnapshot(tmp, final string) error {
	if err := os.Rename(tmp, final); err != nil {
		return err
	}
	return syncDir(filepath.Dir(final))
}

// readSnapshot streams a snapshot: meta and sessions first, then every
// entry; it verifies the checksum at the end. Damage is a CorruptionError.
func readSnapshot(path string, onHeader func(snapMeta, *sessions), onEntry func(*engine.Mutation)) (snapMeta, error) {
	var meta snapMeta
	f, err := os.Open(path)
	if err != nil {
		return meta, err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	var crc hashWriter
	off := int64(0)
	bad := func(why string) error {
		return &raftlog.CorruptionError{File: filepath.Base(path), Offset: off, Why: why}
	}
	read := func(b []byte) error {
		if _, err := io.ReadFull(r, b); err != nil {
			return bad("truncated snapshot")
		}
		crc.Write(b)
		off += int64(len(b))
		return nil
	}
	var u8 [8]byte
	u64 := func() (uint64, error) {
		if err := read(u8[:]); err != nil {
			return 0, err
		}
		return binary.BigEndian.Uint64(u8[:]), nil
	}
	u32 := func() (uint32, error) {
		if err := read(u8[:4]); err != nil {
			return 0, err
		}
		return binary.BigEndian.Uint32(u8[:4]), nil
	}
	var magic [8]byte
	if err := read(magic[:]); err != nil || (string(magic[:]) != snapMagic && string(magic[:]) != oldSnapMagic) {
		return meta, bad("bad snapshot header")
	}
	var errs []error
	get := func() uint64 { v, err := u64(); errs = append(errs, err); return v }
	meta.Index, meta.Term, meta.Clock = get(), get(), int64(get())
	if string(magic[:]) == snapMagic {
		meta.QuotaEpoch, meta.QuotaLimit, meta.HasQuota = get(), int64(get()), true
	}
	if err := errors.Join(errs...); err != nil {
		return meta, err
	}
	nv, err := u32()
	if err != nil || nv > 1024 {
		return meta, bad("bad voter list")
	}
	for i := uint32(0); i < nv; i++ {
		if err := read(u8[:2]); err != nil {
			return meta, err
		}
		name := make([]byte, binary.BigEndian.Uint16(u8[:2]))
		if err := read(name); err != nil {
			return meta, err
		}
		meta.Voters = append(meta.Voters, string(name))
	}
	sess := newSessions()
	swept, err := u64()
	if err != nil {
		return meta, err
	}
	sess.swept = int64(swept)
	ns, err := u32()
	if err != nil {
		return meta, err
	}
	for i := uint32(0); i < ns; i++ {
		errs = errs[:0]
		id, last, highest := get(), int64(get()), get()
		if err := errors.Join(errs...); err != nil {
			return meta, err
		}
		n, err := u32()
		if err != nil || n > 1<<20 {
			return meta, bad("bad session")
		}
		s := &session{last: last, highest: highest, results: make([]sessResult, n)}
		var rb [17]byte
		for j := range s.results {
			if err := read(rb[:]); err != nil {
				return meta, err
			}
			s.results[j] = sessResult{seq: binary.BigEndian.Uint64(rb[:]), res: engine.Result(rb[8]),
				version: binary.BigEndian.Uint64(rb[9:])}
		}
		sess.m[id] = s
	}
	if onHeader != nil {
		onHeader(meta, sess)
	}
	var count uint64
	buf := make([]byte, 0, 64<<10)
	for {
		l, err := u32()
		if err != nil {
			return meta, err
		}
		if l == endOfEntries {
			break
		}
		if l > 3<<20 {
			return meta, bad("snapshot entry too large")
		}
		if cap(buf) < int(l) {
			buf = make([]byte, l)
		}
		buf = buf[:l]
		if err := read(buf); err != nil {
			return meta, err
		}
		m, ok := decodeRecord(buf, onEntry != nil)
		if !ok {
			return meta, bad("bad snapshot entry")
		}
		if onEntry != nil {
			onEntry(&m)
		}
		count++
	}
	n, err := u64()
	if err != nil {
		return meta, err
	}
	sum := crc.sum
	var tail [12]byte
	if _, err := io.ReadFull(r, tail[:]); err != nil {
		return meta, bad("truncated snapshot trailer")
	}
	if n != count || binary.BigEndian.Uint32(tail[:]) != sum || string(tail[4:]) != snapEnd {
		return meta, bad("snapshot checksum mismatch")
	}
	if _, err := r.ReadByte(); err != io.EOF {
		return meta, bad("data after the snapshot trailer")
	}
	return meta, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
