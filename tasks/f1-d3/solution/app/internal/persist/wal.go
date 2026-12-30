// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package persist is the reference write-ahead log, snapshotting and crash
// recovery for crash-recovery tasks (F1-D3 and up).
//
// WAL segments (wal-<firstLSN>.log, 64 MiB, preallocated and zero-filled: zerofill.go) hold batches:
//
//	header  magic u32 | count u32 | firstLSN u64 | bodyLen u32 | bodyCRC u32 | headerCRC u32   (28 bytes)
//	body    count records: kind u8 | keyLen u32 | key | valLen u32 | value | version u64 | expireAt i64 | tombAt i64
//	trailer trailerCRC u32 (CRC of header+body) | commitMagic u32                            (8 bytes)
//
// A batch is acknowledged only after it has been written and fdatasync'ed.
// A power loss leaves a prefix of the bytes written since the last fsync, so
// the torn batch is the last one and everything after the cut is zero (the
// segments are preallocated). On recovery such a batch is dropped, never
// acknowledged: its trailer is missing, or holds only the first bytes of the
// trailer the batch was written with. Any other damage is corruption, and
// the server refuses to start (exit code 3). A changed bit in a complete
// batch never looks torn: the last byte of the trailer belongs to commitMagic,
// and has three bits set.
package persist

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"kvref/internal/engine"
)

const (
	batchMagic   = 0x4B564231 // "KVB1"
	commitMagic  = 0x434D5431 // "CMT1"
	headerBytes  = 28
	trailerBytes = 8
	maxBatchBody = 8 << 20
)

// SegmentBytes is the size of a segment. Only tests change it, before they open a store.
var SegmentBytes int64 = 64 << 20

// syncFile makes the data of a segment durable. Tests replace it to see what is on disk at that moment.
var syncFile = func(f *os.File) error { return f.Sync() }

// fallocate reserves the space of a segment; it is only called with preallocMu held, which is also what a test holds
// to replace it (to make the volume refuse or delay a segment).
var fallocate = syscall.Fallocate

// retryEvery is how often the log tries again to preallocate a segment the volume refused. Tests shorten it,
// before they open a store.
var retryEvery = 200 * time.Millisecond

// syncEvery is how often the log makes the writes of sync=batch durable. Tests shorten it, before they open a store.
var syncEvery = 200 * time.Millisecond

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// reserveSpace makes f, which ends at from, a segment of full size with its space reserved by call (fallocate). It
// calls again if a signal interrupts it: a filesystem that checks for signals while it allocates (tmpfs does, and a
// segment takes a while) fails the call with EINTR, and that is not a volume that refuses the space (writes would be
// answered NO_SPACE until the next try).
func reserveSpace(call func(fd int, mode uint32, off, length int64) error, f *os.File, from int64) error {
	for i := 0; ; i++ {
		if err := call(int(f.Fd()), 0, from, SegmentBytes-from); err != syscall.EINTR || i == 100 {
			return err
		}
	}
}

// ErrNoSpace rejects a write because the log cannot reserve space for it.
var ErrNoSpace = errors.New("no space for the write-ahead log")

// CorruptionError is a damaged file that is not a torn tail.
type CorruptionError struct {
	File   string
	Offset int64
	Why    string
}

func (e *CorruptionError) Error() string {
	return fmt.Sprintf("corruption in %s at offset %d: %s", e.File, e.Offset, e.Why)
}

type Hooks struct {
	ObserveFsync   func(time.Duration)
	SnapshotDone   func()
	SnapshotFailed func(err error)
	Fatal          func(event string, err error) // must not return (exit code 4)
}

type pending struct {
	lsn uint64
	res int64 // bytes reserved for it (counted as if it were a batch of its own)
	m   engine.Mutation
}

// WAL is the log writer: group commit by one goroutine.
type WAL struct {
	dir   string
	sync  bool // sync=always
	hooks Hooks

	mu       sync.Mutex
	cond     *sync.Cond // signals the writer
	room     *sync.Cond // signals awaitRoom: the room changed, or the volume refused the next segment
	queue    []pending
	nextLSN  uint64
	reserved int64 // bytes queued but not yet written
	spill    int64 // of reserved, the bytes the writer will put in the next segment (see reserve)
	seg      *os.File
	segOff   int64
	next     *os.File    // preallocated next segment (temporary name), or nil
	full     bool        // the volume refused the next segment: the last attempt to preallocate it failed
	filling  bool        // the next segment is being preallocated (and zero-filled: up to a second): nobody asks for another
	waiters  int         // writes waiting for room (awaitRoom)
	hurry    atomic.Bool // the log needs the segment being zero-filled now: the fill stops early (zerofill.go)
	snapping atomic.Bool // a snapshot is being written: the zero-fill waits (zerofill.go)
	retry    time.Duration
	syncGap  time.Duration
	segments []segInfo
	closed   bool
	walBytes atomic.Int64

	durable  atomic.Uint64 // highest durable LSN (sync=always) or written LSN (batch)
	durMu    sync.Mutex
	durCond  *sync.Cond
	appended atomic.Uint64 // highest LSN handed to the log
}

type segInfo struct {
	path    string
	first   uint64
	lastLSN uint64
}

func segName(first uint64) string { return fmt.Sprintf("wal-%020d.log", first) }

// Append is the engine's LogFunc: called under the engine lock.
//
// A write is admitted only into space the log has reserved already, so that it can be made durable even when the
// volume is full. When there is no such space yet the write has to wait for it (backpressure), unless the volume has
// refused it: NO_SPACE on a volume that has room would be wrong. The engine waits without its lock (LogBusy), because the
// space can be as late as the fsync that the writer is in.
func (w *WAL) Append(m *engine.Mutation) (uint64, error) {
	// Reserve conservatively: every record as if it were a batch of its own,
	// so an admitted write always fits even when the volume is full.
	size := int64(recordSize(m)) + headerBytes + trailerBytes
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.reserve(size) {
		if w.refuses(size) {
			return 0, ErrNoSpace // without effect
		}
		return 0, engine.LogBusy(func() { w.awaitRoom(size) })
	}
	lsn := w.nextLSN
	w.nextLSN++
	w.queue = append(w.queue, pending{lsn: lsn, res: size, m: *m})
	w.appended.Store(lsn)
	w.cond.Signal()
	return lsn, nil
}

// reserve admits a record whose reservation is size bytes (w.mu held) and counts it as reserved.
//
// The writer takes the queue in order, and moves to the next segment when the record at its head does not fit in
// what is left of the current one; that tail is wasted. So a record is admitted if it fits behind the records queued
// for the current segment, or, when it does not and the next segment exists, behind the records queued for that one
// (spill): these are the only places certain to have room, because the volume may have no third segment. Counting
// the tail of the current segment and the next segment as one pool of space would admit up to a record that the
// writer then finds no room for, and it would wait for a segment it is never given.
//
// What reserve reads changes when a batch is written, when a preallocation ends and when the log closes, and awaitRoom
// is woken then (w.room). A rotation changes it too, but never in favour of a record that waits: the records queued
// for the next segment are queued for the new current one, the same sum, and room for more comes with the next
// segment, whose preallocation (started by the rotation) ends with a wake-up.
func (w *WAL) reserve(size int64) bool {
	switch {
	case w.fitsHere(size):
	case w.fitsNext(size):
		w.spill += size
	default:
		return false
	}
	w.reserved += size
	return true
}

// fitsHere and fitsNext are the two places of reserve: the current segment and the next one (w.mu held).
func (w *WAL) fitsHere(size int64) bool {
	return w.spill == 0 && w.segOff+w.reserved+size <= SegmentBytes
}
func (w *WAL) fitsNext(size int64) bool { return w.next != nil && w.spill+size <= SegmentBytes }

// refuses reports whether a record that does not fit is given up (w.mu held): it fits in no segment, the log is
// closing, or the volume has refused the next segment. In every other case a segment is on its way, being preallocated
// or to be once the writer has moved on.
func (w *WAL) refuses(size int64) bool {
	return w.closed || size > SegmentBytes || (w.next == nil && w.full)
}

// awaitRoom returns when a record whose reservation is size bytes fits, or is refused. Another record may take the room
// before the caller gets back to Append.
func (w *WAL) awaitRoom(size int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for !w.fitsHere(size) && !w.fitsNext(size) && !w.refuses(size) {
		if w.next == nil {
			w.hurry.Store(true) // the room it waits for is the segment being filled
		}
		w.waiters++
		w.room.Wait()
		w.waiters--
	}
}

func recordSize(m *engine.Mutation) int {
	return 1 + 4 + len(m.Key) + 4 + len(m.Value) + 8 + 8 + 8
}

func encodeRecord(b []byte, m *engine.Mutation) []byte {
	b = append(b, m.Kind)
	b = binary.BigEndian.AppendUint32(b, uint32(len(m.Key)))
	b = append(b, m.Key...)
	b = binary.BigEndian.AppendUint32(b, uint32(len(m.Value)))
	b = append(b, m.Value...)
	b = binary.BigEndian.AppendUint64(b, m.Version)
	b = binary.BigEndian.AppendUint64(b, uint64(m.ExpireAt))
	b = binary.BigEndian.AppendUint64(b, uint64(m.TombAt))
	return b
}

// decodeRecord parses the record at the start of b and returns what follows it. The value of the mutation is still in b.
func decodeRecord(b []byte) (engine.Mutation, []byte, bool) {
	var m engine.Mutation
	if len(b) < 1+4 {
		return m, nil, false
	}
	m.Kind = b[0]
	kl := int(binary.BigEndian.Uint32(b[1:]))
	b = b[5:]
	if len(b) < kl+4 {
		return m, nil, false
	}
	m.Key = string(b[:kl])
	vl := int(binary.BigEndian.Uint32(b[kl:]))
	b = b[kl+4:]
	if len(b) < vl+24 {
		return m, nil, false
	}
	if m.Kind == engine.MutPut {
		m.Value = b[:vl:vl]
	}
	b = b[vl:]
	m.Version = binary.BigEndian.Uint64(b)
	m.ExpireAt = int64(binary.BigEndian.Uint64(b[8:]))
	m.TombAt = int64(binary.BigEndian.Uint64(b[16:]))
	return m, b[24:], m.Kind == engine.MutPut || m.Kind == engine.MutDel
}

// WaitDurable blocks until lsn is durable (0 returns at once).
func (w *WAL) WaitDurable(lsn uint64) {
	if lsn == 0 || w.durable.Load() >= lsn {
		return
	}
	w.durMu.Lock()
	for w.durable.Load() < lsn {
		w.durCond.Wait()
	}
	w.durMu.Unlock()
}

func (w *WAL) LastLSN() uint64    { return w.appended.Load() }
func (w *WAL) DurableLSN() uint64 { return w.durable.Load() }
func (w *WAL) WALBytes() int64    { return w.walBytes.Load() }

// run is the group-commit loop.
func (w *WAL) run() {
	var buf []byte
	for {
		w.mu.Lock()
		for len(w.queue) == 0 && !w.closed {
			w.cond.Wait()
		}
		if len(w.queue) == 0 && w.closed {
			w.mu.Unlock()
			return
		}
		// Take as many records as fit in one batch and in the current segment.
		room := SegmentBytes - w.segOff - headerBytes - trailerBytes
		if room <= 0 && w.next == nil {
			w.hurry.Store(true)
			w.mu.Unlock()
			time.Sleep(time.Millisecond)
			continue
		}
		var take []pending
		body := 0
		var res int64
		for _, p := range w.queue {
			sz := recordSize(&p.m)
			if len(take) > 0 && (int64(body+sz) > room || body+sz > maxBatchBody) {
				break
			}
			if int64(body+sz) > room {
				break
			}
			take = append(take, p)
			body += sz
			res += p.res
		}
		rotate := len(take) == 0 // the first record does not fit: move to the next segment
		w.mu.Unlock()
		if rotate {
			if err := w.rotate(); err != nil {
				w.hooks.Fatal("wal_rotate_failed", err)
			}
			continue
		}
		buf = buf[:0]
		buf = binary.BigEndian.AppendUint32(buf, batchMagic)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(take)))
		buf = binary.BigEndian.AppendUint64(buf, take[0].lsn)
		buf = binary.BigEndian.AppendUint32(buf, uint32(body))
		buf = binary.BigEndian.AppendUint32(buf, 0) // body CRC, patched below
		buf = binary.BigEndian.AppendUint32(buf, 0) // header CRC, patched below
		for i := range take {
			buf = encodeRecord(buf, &take[i].m)
		}
		binary.BigEndian.PutUint32(buf[20:], crc32.Checksum(buf[headerBytes:], castagnoli))
		binary.BigEndian.PutUint32(buf[24:], crc32.Checksum(buf[:24], castagnoli))
		buf = binary.BigEndian.AppendUint32(buf, crc32.Checksum(buf, castagnoli))
		buf = binary.BigEndian.AppendUint32(buf, commitMagic)
		if _, err := w.seg.WriteAt(buf, w.segOff); err != nil {
			w.hooks.Fatal("wal_write_failed", err)
		}
		if w.sync {
			t0 := time.Now()
			if err := syscall.Fdatasync(int(w.seg.Fd())); err != nil {
				w.hooks.Fatal("fsync_failed", err)
			}
			if w.hooks.ObserveFsync != nil {
				w.hooks.ObserveFsync(time.Since(t0))
			}
		}
		last := take[len(take)-1].lsn
		w.mu.Lock()
		w.segOff += int64(len(buf))
		clear(w.queue[:len(take)]) // the array stays in use, and must not keep values that clients replace
		w.queue = w.queue[len(take):]
		w.reserved -= res
		w.spill = min(w.spill, w.reserved) // the records for the next segment are the last in the queue
		w.segments[len(w.segments)-1].lastLSN = last
		needNext := w.next == nil && !w.filling && w.segOff > SegmentBytes/4
		w.room.Broadcast()
		w.mu.Unlock()
		w.setDurable(last)
		if needNext {
			go w.preallocate()
		}
	}
}

func (w *WAL) setDurable(lsn uint64) {
	w.durMu.Lock()
	if lsn > w.durable.Load() {
		w.durable.Store(lsn)
	}
	w.durCond.Broadcast()
	w.durMu.Unlock()
}

// fdatasync makes the data of a segment durable while the writer may move on and close the segment. The descriptor
// is held for the duration of the call (Control), so that it is not closed, and its number not given to another
// file, under it. A segment that was closed before has nothing left to sync: the writer syncs it before it moves on.
func fdatasync(f *os.File) error {
	rc, err := f.SyscallConn()
	if err != nil {
		return nil
	}
	var serr error
	if err := rc.Control(func(fd uintptr) { serr = syscall.Fdatasync(int(fd)) }); err != nil {
		return nil // closed
	}
	return serr
}

// syncLoop makes batch-mode writes durable at least every syncEvery (200 ms).
func (w *WAL) syncLoop() {
	for range time.Tick(w.syncGap) {
		w.mu.Lock()
		closed := w.closed
		w.mu.Unlock()
		if closed {
			return
		}
		w.syncWritten()
	}
}

// syncWritten makes durable what the writer has written. With sync=always the writer has done that itself.
func (w *WAL) syncWritten() {
	if w.sync {
		return
	}
	w.mu.Lock()
	f := w.seg
	w.mu.Unlock()
	t0 := time.Now()
	if err := fdatasync(f); err != nil {
		w.hooks.Fatal("fsync_failed", err)
	}
	if w.hooks.ObserveFsync != nil {
		w.hooks.ObserveFsync(time.Since(t0))
	}
}

// Settle returns once every write applied so far is durable, with either value of sync.
func (w *WAL) Settle() {
	w.WaitDurable(w.LastLSN())
	w.syncWritten()
}

var preallocMu sync.Mutex

// preallocate creates the next segment ahead of time: it reserves the space (fallocate) and zero-fills the segment
// (zeroFill, up to about a second), and only then is the segment next. While it is under way, writes that find no room
// wait for it (awaitRoom), and so does the writer if it needs the segment (rotate waits for preallocMu); either makes the
// fill stop early (hurry), so they wait about as long as for the fallocate alone. If the volume refuses it (a full
// volume), or the zero-fill fails, Append rejects them until a later attempt succeeds.
func (w *WAL) preallocate() {
	preallocMu.Lock()
	defer preallocMu.Unlock()
	w.mu.Lock()
	if w.next != nil || w.closed {
		w.mu.Unlock()
		return
	}
	w.filling = true
	w.mu.Unlock()
	tmp := filepath.Join(w.dir, "wal-next.tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err == nil {
		err = reserveSpace(fallocate, f, 0)
		if err == nil {
			// The space is reserved: a fill that fails (an I/O error on a volume that has the space) leaves a segment
			// as good as one that was never filled, once it is synced. Only a volume that refuses the space, or the
			// sync, makes the log refuse writes.
			if zeroFill(f, SegmentBytes, w.hurry.Load, w.snapping.Load) != nil {
				err = f.Sync()
			}
		}
		if err != nil {
			f.Close()
			os.Remove(tmp)
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.filling = false
	if err != nil {
		w.full = true
	} else {
		w.next = f
		w.full = false
	}
	w.room.Broadcast() // the writes waiting for it: there is room now, or there will be none
}

// retryLoop keeps trying to preallocate while the volume is full.
func (w *WAL) retryLoop() {
	for range time.Tick(w.retry) {
		w.mu.Lock()
		need := w.next == nil && !w.closed
		closed := w.closed
		w.mu.Unlock()
		if closed {
			return
		}
		if need {
			w.preallocate()
		}
	}
}

func (w *WAL) rotate() error {
	w.mu.Lock()
	next := w.next
	w.mu.Unlock()
	if next == nil {
		w.hurry.Store(true) // the writer waits for the segment being filled, if one is
		w.preallocate()
		w.mu.Lock()
		next = w.next
		w.mu.Unlock()
		if next == nil {
			time.Sleep(50 * time.Millisecond)
			return nil
		}
	}
	w.mu.Lock()
	first := w.nextLSN
	if len(w.queue) > 0 {
		first = w.queue[0].lsn
	}
	w.mu.Unlock()
	// The old segment must be durable before a newer one exists: recovery
	// accepts a torn tail only in the newest segment. With sync=always the
	// last batch is durable already; with sync=batch it may not be.
	old := w.seg
	if old != nil {
		if err := syncFile(old); err != nil {
			return err
		}
	}
	name := filepath.Join(w.dir, segName(first))
	if err := os.Rename(filepath.Join(w.dir, "wal-next.tmp"), name); err != nil {
		return err
	}
	if err := syncDir(w.dir); err != nil {
		return err
	}
	w.mu.Lock()
	w.seg, w.next, w.segOff = next, nil, 0
	w.spill = 0 // the records queued for the next segment are queued for this one now
	// The hurry was for the segment just taken. The next one may take its time, unless writes wait for room still
	// (they then wait for it: rotation gives them none, see reserve).
	w.hurry.Store(w.waiters > 0)
	w.segments = append(w.segments, segInfo{path: name, first: first})
	w.walBytes.Add(SegmentBytes)
	w.mu.Unlock()
	if old != nil {
		old.Close()
	}
	go w.preallocate()
	return nil
}

// DropBefore deletes segments whose records all have LSN <= upTo.
func (w *WAL) DropBefore(upTo uint64) {
	w.mu.Lock()
	var keep, drop []segInfo
	for i, s := range w.segments {
		if i < len(w.segments)-1 && s.lastLSN != 0 && s.lastLSN <= upTo && w.segments[i+1].first <= upTo+1 {
			drop = append(drop, s)
		} else {
			keep = append(keep, s)
		}
	}
	w.segments = keep
	w.mu.Unlock()
	for _, s := range drop {
		os.Remove(s.path)
		w.walBytes.Add(-SegmentBytes)
	}
	if len(drop) > 0 {
		syncDir(w.dir)
	}
}

func (w *WAL) Close() {
	w.mu.Lock()
	w.closed = true
	w.hurry.Store(true) // a fill under way ends at its next chunk
	w.cond.Broadcast()
	w.room.Broadcast() // a write waiting for room is refused
	w.mu.Unlock()
	w.syncWritten()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func listSegments(dir string) ([]segInfo, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []segInfo
	for _, e := range ents {
		var first uint64
		if n, _ := fmt.Sscanf(e.Name(), "wal-%020d.log", &first); n == 1 {
			out = append(out, segInfo{path: filepath.Join(dir, e.Name()), first: first})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].first < out[j].first })
	return out, nil
}
