// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package raftlog implements the durable Raft log for each replica. It uses
// preallocated segment files of CRC-protected batches written by one
// goroutine with group commit, read back by index for lagging followers, and
// compacted behind snapshots.
//
// Segments (log-<seq>.seg, SegmentBytes each, preallocated and zero-filled)
// hold batches in write order:
//
//	header  magic u32 | kind u8 | 0 u8[3] | count u32 | first u64 | commit u64 | term u64 | bodyLen u32 | bodyCRC u32 | headerCRC u32   (48 bytes)
//	body    count entries: term u64 | type u8 | dataLen u32 | data
//	trailer commitMagic u32 | crc u32 (of header and body)                                                                        (8 bytes)
//
// A batch of entries starting at first replaces every entry from first on
// (a follower overwriting a conflicting suffix just writes the new entries).
// A reset batch says that the log restarts after the snapshot (first-1,
// term), as after installing a snapshot from the leader. Replaying the
// batches in order therefore yields the current log. commit records the
// commit index known when the batch was written, so recovery can apply the
// entries that were committed before the crash.
//
// A batch is reported durable only after it has been written and, with
// sync=always, fdatasync'ed. On recovery a batch that was torn by a power
// loss (its tail and everything after it are zeros) ends the log; any other
// damage is corruption, and the server refuses to start (exit code 3).
package raftlog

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

	"kvref/internal/raft"
)

const (
	// A node can host dozens of mostly idle child groups. Keep the
	// initial reservation small while fitting the largest encoded batch.
	SegmentBytes = 16 << 20
	batchMagic   = 0x524C4234 // "RLB4"
	commitMagic  = 0x434D5434 // "CMT4"
	headerBytes  = 48
	trailerBytes = 8
	entryHeader  = 13
	maxBatchBody = 8 << 20
	kindEntries  = 1
	kindReset    = 2
	// fullMargin: with less than this much space reserved (the rest of the
	// current segment, and the next one once it is preallocated) the log is
	// short of room: Room says RoomWait or RoomFull, and a leader stops
	// proposing (it holds writes for a segment that is on its way, and
	// refuses them when the volume refused it), so that the entries it
	// proposed before still fit. The log itself refuses nothing it is given:
	// Append always queues, and the writer waits for a segment if it needs one.
	fullMargin = 4 << 20
	// closeWait: how long Close waits for the writer to write what is queued
	// (it does not wait for a writer that needs a segment it is not given),
	// and then, at most half of it, for the writer to stop.
	closeWait = time.Second
)

// fallocate reserves the space of a preallocated segment. It is only called
// with preallocMu held, which is also what replaces it (SetFallocate).
var fallocate = syscall.Fallocate

// retryEvery is how often the log tries again to preallocate a segment it
// needs. Tests shorten it, before they open a log.
var retryEvery = 200 * time.Millisecond

// SetFallocate replaces the function that reserves the space of a preallocated
// segment and returns the function that puts the old one back. It is a test
// seam, exported only because the tests of package replica need it (those of
// this package use the variable): the production code never calls it. Tests use
// it to make the volume refuse a segment or be slow to give one. Both calls
// wait for the preallocation in progress, so a replacement that blocks must be
// released before the restore runs.
func SetFallocate(f func(fd int, mode uint32, off, length int64) error) (restore func()) {
	preallocMu.Lock()
	old := fallocate
	fallocate = f
	preallocMu.Unlock()
	return func() {
		preallocMu.Lock()
		fallocate = old
		preallocMu.Unlock()
	}
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// reserveSpace reserves size bytes for f with call (fallocate), again if a signal interrupts it: a filesystem that
// checks for signals while it allocates (tmpfs does, and a segment takes a while) fails the call with EINTR, and that
// is not a volume that refuses the space (the log would be Full, and answer NO_SPACE, until its next try).
func reserveSpace(call func(fd int, mode uint32, off, length int64) error, f *os.File, size int64) error {
	for i := 0; ; i++ {
		err := call(int(f.Fd()), 0, 0, size)
		if errors.Is(err, syscall.EOPNOTSUPP) || errors.Is(err, syscall.ENOSYS) {
			// Some local filesystems cannot fallocate. Write the new tail so
			// capacity is charged now rather than manufacturing a sparse file.
			stat, err := f.Stat()
			if err != nil {
				return err
			}
			zeros := make([]byte, 256<<10)
			for offset := stat.Size(); offset < size; {
				amount := min(int64(len(zeros)), size-offset)
				written, err := f.WriteAt(zeros[:amount], offset)
				if err != nil {
					return err
				}
				offset += int64(written)
			}
			return nil
		}
		if err != syscall.EINTR || i == 100 {
			return err
		}
	}
}

// Room says what the log can do with new entries, from the space it has
// reserved: the rest of the current segment, and the next segment once it is
// preallocated.
type Room uint8

const (
	// RoomOK: at least fullMargin bytes are reserved.
	RoomOK Room = iota
	// RoomWait: less than that is reserved, and the next segment is on its
	// way, so entries should wait for it (backpressure): the volume has not
	// refused it.
	RoomWait
	// RoomFull: less than that is reserved and the volume refused the next
	// segment, so entries are refused until a later try succeeds.
	RoomFull
)

// CorruptionError is a damaged file that is not a torn tail.
type CorruptionError struct {
	File   string
	Offset int64
	Why    string
}

func (e *CorruptionError) Error() string {
	return fmt.Sprintf("corruption in %s at offset %d: %s", e.File, e.Offset, e.Why)
}

// Hooks connect the log to its owner.
type Hooks struct {
	Stable       func(index, term uint64) // entries through index (term) are durable
	ObserveFsync func(time.Duration)
	Fatal        func(event string, err error) // must not return (exit code 4)
	// RoomChanged is called, by the goroutine that tried to preallocate a
	// segment, when the outcome changed what Room reports. It must not block.
	RoomChanged func()
}

type segment struct {
	path     string
	seq      uint64
	maxIndex uint64 // highest entry index written in it
	f        *os.File
}

// loc is where a run of current entries lives on disk.
type loc struct {
	seg   *segment
	off   int64
	size  int
	first uint64
	n     int // entries of the batch still current (a later batch may have replaced its tail)
}

type item struct {
	reset   bool
	index   uint64 // reset: snapshot index
	term    uint64 // reset: snapshot term
	entries []raft.Entry
	commit  uint64
}

// A call to Sync seals the pending items into their own group. The writer
// retains this group at the head of the queue until it completes, so Close
// can also wake a caller whose write is blocked inside the filesystem.
type syncGroup struct {
	items []item
	done  chan error
}

// Log is a durable Raft log.
type Log struct {
	dir   string
	sync  bool
	hooks Hooks

	mu        sync.Mutex
	cond      *sync.Cond
	queue     []item
	syncs     []syncGroup // sealed groups, in order, ahead of queue
	busy      bool        // the writer holds items it has not finished writing
	closed    bool
	segs      []*segment
	cur       *segment
	curOff    int64
	next      *os.File // preallocated next segment, or nil
	nextSeq   uint64
	nextFail  bool // the last attempt to preallocate the next segment failed: the volume refused it
	stalled   bool // the writer needs the next segment and there is none (it waits in rotate)
	retry     time.Duration
	locs      []loc
	base      uint64 // the log restarts after base (reset marker or compaction)
	baseTerm  uint64
	baseKnown bool
	last      uint64
	room      atomic.Uint32 // Room, kept up to date by updateRoom
	bytes     atomic.Int64  // size of the segment files
	appended  atomic.Int64  // bytes written since open
	queued    atomic.Int64  // bytes of entry data handed to Append that the writer has not written yet
	closeErr  error         // reason a pending or future Sync cannot complete
	done      chan struct{} // closed when the writer has stopped

	// Recovery results.
	runs   []raft.TermRun
	commit uint64
}

var errClosed = errors.New("log closed")

func segName(seq uint64) string { return fmt.Sprintf("log-%020d.seg", seq) }

// Open recovers the log in dir and starts the writer.
func Open(dir string, alwaysSync bool, hooks Hooks) (*Log, error) {
	l := &Log{dir: dir, sync: alwaysSync, hooks: hooks, done: make(chan struct{}),
		retry: retryEvery}
	l.cond = sync.NewCond(&l.mu)
	if err := l.recover(); err != nil {
		l.closeFiles()
		return nil, err
	}
	if l.cur == nil {
		if err := l.newSegment(); err != nil {
			return nil, err
		}
	}
	l.updateRoom()
	go l.run()
	go l.preallocLoop()
	if l.curOff > SegmentBytes/4 {
		go l.preallocate() // a recovered log that is that far into its segment needs the next one: do not wait for the next try
	}
	if !alwaysSync {
		go l.syncLoop()
	}
	return l, nil
}

// First returns the first index the log holds (Last+1 if none).
func (l *Log) First() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.locs) == 0 {
		return l.last + 1
	}
	return l.locs[0].first
}

// Last returns the last index (base if the log is empty).
func (l *Log) Last() uint64 { l.mu.Lock(); defer l.mu.Unlock(); return l.last }

// Base returns the index the log starts after, its term, and whether the
// term is known (a reset marker) or not (older entries were compacted).
func (l *Log) Base() (uint64, uint64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.base, l.baseTerm, l.baseKnown
}

// Terms returns the terms of [First, Last] as recovered.
func (l *Log) Terms() []raft.TermRun { return l.runs }

// CommitHint is the highest commit index recorded in the log.
func (l *Log) CommitHint() uint64 { return min(l.commit, l.last) }

// Room says whether the log can take new entries.
func (l *Log) Room() Room { return Room(l.room.Load()) }

// Full reports whether the log cannot take new entries: the reserved space is
// nearly exhausted and the volume refused the next segment. A segment that is
// only being preallocated is not that (Room reports RoomWait).
func (l *Log) Full() bool { return l.Room() == RoomFull }

// Bytes is the size of the segment files on disk.
func (l *Log) Bytes() int64 { return l.bytes.Load() }

// Appended is the number of bytes written since Open.
func (l *Log) Appended() int64 { return l.appended.Load() }

// Queued is how many bytes of entry data the log holds that the writer has not
// written yet: what was handed to Append and waits in the queue, or in the
// group the writer is working on. It grows without bound while the writer waits
// for a segment (a late one, or one the volume refuses), so the node limits
// what it takes in (replica: maxQueued).
func (l *Log) Queued() int64 { return l.queued.Load() }

// dataBytes is the entry data in ents, counted as Queued counts it.
func dataBytes(ents []raft.Entry) int64 {
	var n int64
	for i := range ents {
		n += int64(len(ents[i].Data))
	}
	return n
}

// Append queues entries, which replace every entry from ents[0].Index on, and
// the current commit index. The Stable hook reports them durable.
func (l *Log) Append(ents []raft.Entry, commit uint64) {
	l.mu.Lock()
	l.queue = append(l.queue, item{entries: ents, commit: commit})
	l.queued.Add(dataBytes(ents))
	l.cond.Signal()
	l.mu.Unlock()
}

// Reset queues a marker: the log restarts after snapshot (index, term).
func (l *Log) Reset(index, term uint64) {
	l.mu.Lock()
	l.queue = append(l.queue, item{reset: true, index: index, term: term})
	l.cond.Signal()
	l.mu.Unlock()
}

// Sync waits for the items already admitted, including any reset marker,
// and makes them durable even in batch mode. A later append cannot extend
// this wait, even if it needs a segment that is not available.
func (l *Log) Sync() error {
	l.mu.Lock()
	if l.closed {
		err := l.closeErr
		l.mu.Unlock()
		return err
	}
	done := make(chan error, 1)
	l.syncs = append(l.syncs, syncGroup{items: l.queue, done: done})
	l.queue = nil
	l.cond.Signal()
	l.mu.Unlock()
	return <-done
}

// stop wakes even a Sync behind a writer that cannot obtain its next
// segment. Completion and cancellation are ordered by mu, so each caller
// receives exactly one result.
func (l *Log) stop(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	l.closed, l.closeErr = true, err
	for _, g := range l.syncs {
		g.done <- err
	}
	l.syncs = nil
	l.cond.Broadcast()
}

func (l *Log) fatal(event string, err error) {
	l.stop(err)
	l.hooks.Fatal(event, err)
}

// Close stops the writer after it wrote what is queued. It does not wait for
// a writer that needs a segment it is not given (a volume that refuses it, or
// is late with it): such a writer can not write what is queued, and never
// reported it durable, so nothing is promised that is lost. Nor does it wait
// for more than closeWait for a writer that is making progress, and a server
// told to stop must be gone within 5 s (REQ-F1-OPS-001).
func (l *Log) Close() {
	for end := time.Now().Add(closeWait); ; time.Sleep(2 * time.Millisecond) {
		l.mu.Lock()
		quiet := (len(l.queue) == 0 && len(l.syncs) == 0 && !l.busy) || l.stalled || l.closed
		l.mu.Unlock()
		if quiet || time.Now().After(end) {
			break
		}
	}
	l.stop(errClosed)
	select { // a writer that waits for a segment notices within 50 ms (rotate); one in a preallocation, when it ends
	case <-l.done:
	case <-time.After(closeWait / 2):
	}
	l.mu.Lock()
	cur := l.cur // the segment the writer ended in: it may have moved to the next one while Close waited
	l.mu.Unlock()
	if cur != nil {
		syscall.Fdatasync(int(cur.f.Fd()))
	}
}

func (l *Log) closeFiles() {
	for _, s := range l.segs {
		if s.f != nil {
			s.f.Close()
		}
	}
}

// ---------------------------------------------------------------- reading

// readWindow is how much of the log Read reads at once when batches follow
// each other in a segment (a batch can be one entry: a read per batch would
// make a read of the log cost a system call per entry).
const readWindow = 1 << 20

// readBuf is what a Read works in, recycled between reads.
type readBuf struct {
	b    []byte
	wins []loc // the batches in b
}

var readBufs = sync.Pool{New: func() any { return new(readBuf) }}

// Read calls fn with entries [lo, hi) of the current log, in order, up to
// maxBytes (at least one entry). Data aliases a buffer that is reused after
// the call, so fn must copy what it keeps. It fails if lo is no longer in the
// log; the entries passed to fn before a failure stay passed.
func (l *Log) Read(lo, hi uint64, maxBytes int, fn func(e *raft.Entry)) error {
	rb := readBufs.Get().(*readBuf)
	defer readBufs.Put(rb)
	n, size := 0, 0
	var e raft.Entry // one for all: fn gets a pointer to it
	for lo < hi {
		l.mu.Lock()
		k := sort.Search(len(l.locs), func(k int) bool { return l.locs[k].first+uint64(l.locs[k].n) > lo })
		if k == len(l.locs) || l.locs[k].first > lo {
			l.mu.Unlock()
			return fmt.Errorf("entry %d is not in the log", lo)
		}
		// The batch with lo and the ones right behind it in the same segment, as far as the window goes.
		first := l.locs[k]
		end := first.off + int64(first.size)
		j := k + 1
		for ; j < len(l.locs); j++ {
			nx := l.locs[j]
			if nx.seg != first.seg || nx.off != end || end+int64(nx.size)-first.off > readWindow {
				break
			}
			end += int64(nx.size)
		}
		rb.wins = append(rb.wins[:0], l.locs[k:j]...)
		l.mu.Unlock()
		if cap(rb.b) < int(end-first.off) {
			rb.b = make([]byte, end-first.off)
		}
		win := rb.b[:end-first.off]
		if _, err := first.seg.f.ReadAt(win, first.off); err != nil {
			return err
		}
		for _, lc := range rb.wins {
			if lo >= hi {
				return nil
			}
			buf := win[lc.off-first.off : lc.off-first.off+int64(lc.size)]
			body, h, err := checkBatch(buf, lc.seg.path, lc.off)
			if err != nil {
				return err
			}
			// Only the entries of the batch that are still current, and none before lo or past hi.
			for idx, i := h.first, 0; i < lc.n && lo < hi; idx, i = idx+1, i+1 {
				if len(body) < entryHeader {
					return &CorruptionError{File: filepath.Base(lc.seg.path), Offset: lc.off, Why: "bad entry in batch"}
				}
				dl := int(binary.BigEndian.Uint32(body[9:]))
				if len(body) < entryHeader+dl {
					return &CorruptionError{File: filepath.Base(lc.seg.path), Offset: lc.off, Why: "bad entry in batch"}
				}
				if idx >= lo {
					s := dl + 32
					if n > 0 && size+s > maxBytes {
						return nil
					}
					e = raft.Entry{Index: idx, Term: binary.BigEndian.Uint64(body), Type: raft.EntryType(body[8])}
					if dl > 0 {
						e.Data = body[entryHeader : entryHeader+dl : entryHeader+dl]
					}
					fn(&e)
					n, size, lo = n+1, size+s, idx+1
				}
				body = body[entryHeader+dl:]
			}
		}
	}
	return nil
}

// Entries is Read that returns the entries, each with a copy of its data of
// its own (the state machine keeps values, and a shared buffer would keep a
// whole batch alive for as long as one of them lives).
func (l *Log) Entries(lo, hi uint64, maxBytes int) ([]raft.Entry, error) {
	var out []raft.Entry
	err := l.Read(lo, hi, maxBytes, func(e *raft.Entry) {
		c := *e
		if len(e.Data) > 0 {
			c.Data = make([]byte, len(e.Data))
			copy(c.Data, e.Data)
		}
		out = append(out, c)
	})
	return out, err
}

// checkBatch verifies one complete batch of entries and returns its body.
func checkBatch(b []byte, path string, off int64) (body []byte, h header, err error) {
	h, ok := parseHeader(b)
	if !ok || h.kind != kindEntries {
		return nil, h, &CorruptionError{File: filepath.Base(path), Offset: off, Why: "bad batch header"}
	}
	body = b[headerBytes : headerBytes+int(h.bodyLen)]
	if crc32.Checksum(body, castagnoli) != h.bodyCRC {
		return nil, h, &CorruptionError{File: filepath.Base(path), Offset: off, Why: "batch body checksum mismatch"}
	}
	return body, h, nil
}

type header struct {
	kind    byte
	count   uint32
	first   uint64
	commit  uint64
	term    uint64
	bodyLen uint32
	bodyCRC uint32
}

func parseHeader(b []byte) (header, bool) {
	var h header
	if len(b) < headerBytes || binary.BigEndian.Uint32(b) != batchMagic ||
		crc32.Checksum(b[:44], castagnoli) != binary.BigEndian.Uint32(b[44:]) {
		return h, false
	}
	h.kind = b[4]
	h.count = binary.BigEndian.Uint32(b[8:])
	h.first = binary.BigEndian.Uint64(b[12:])
	h.commit = binary.BigEndian.Uint64(b[20:])
	h.term = binary.BigEndian.Uint64(b[28:])
	h.bodyLen = binary.BigEndian.Uint32(b[36:])
	h.bodyCRC = binary.BigEndian.Uint32(b[40:])
	return h, (h.kind == kindEntries || h.kind == kindReset) && h.bodyLen <= maxBatchBody+(2<<20)
}

func encodeBatch(buf []byte, kind byte, first, commit, term uint64, ents []raft.Entry) []byte {
	start := len(buf)
	buf = binary.BigEndian.AppendUint32(buf, batchMagic)
	buf = append(buf, kind, 0, 0, 0)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(ents)))
	buf = binary.BigEndian.AppendUint64(buf, first)
	buf = binary.BigEndian.AppendUint64(buf, commit)
	buf = binary.BigEndian.AppendUint64(buf, term)
	buf = binary.BigEndian.AppendUint32(buf, 0) // body length, patched below
	buf = binary.BigEndian.AppendUint32(buf, 0) // body CRC, patched below
	buf = binary.BigEndian.AppendUint32(buf, 0) // header CRC, patched below
	for i := range ents {
		buf = binary.BigEndian.AppendUint64(buf, ents[i].Term)
		buf = append(buf, byte(ents[i].Type))
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(ents[i].Data)))
		buf = append(buf, ents[i].Data...)
	}
	h := buf[start:]
	body := h[headerBytes:]
	binary.BigEndian.PutUint32(h[36:], uint32(len(body)))
	binary.BigEndian.PutUint32(h[40:], crc32.Checksum(body, castagnoli))
	binary.BigEndian.PutUint32(h[44:], crc32.Checksum(h[:44], castagnoli))
	total := crc32.Checksum(h, castagnoli)
	buf = binary.BigEndian.AppendUint32(buf, commitMagic)
	return binary.BigEndian.AppendUint32(buf, total)
}

// ---------------------------------------------------------------- writing

func (l *Log) run() {
	defer close(l.done)
	var buf []byte
	for {
		l.mu.Lock()
		for len(l.queue) == 0 && len(l.syncs) == 0 && !l.closed {
			l.cond.Wait()
		}
		if l.closed {
			l.mu.Unlock()
			return
		}
		items := l.queue
		forceSync := len(l.syncs) != 0
		if forceSync {
			items = l.syncs[0].items
		} else {
			l.queue = nil
		}
		l.busy = true
		l.mu.Unlock()

		// Write every queued item, then make them durable with one fdatasync
		// per segment written (group commit).
		written := map[*segment]bool{}
		var ops []indexOp
		var lastIdx, lastTerm uint64
		for _, it := range items {
			if it.reset {
				buf = encodeBatch(buf[:0], kindReset, it.index+1, it.index, it.term, nil)
				off, ok := l.place(len(buf))
				if !ok {
					return
				}
				if !l.write(buf, off, written) {
					return
				}
				ops = append(ops, indexOp{reset: true, index: it.index, term: it.term})
				continue
			}
			for ents := it.entries; len(ents) > 0; {
				n, body := 0, 0
				for n < len(ents) && (n == 0 || body+entryHeader+len(ents[n].Data) <= maxBatchBody) {
					body += entryHeader + len(ents[n].Data)
					n++
				}
				part := ents[:n]
				ents = ents[n:]
				buf = encodeBatch(buf[:0], kindEntries, part[0].Index, it.commit, 0, part)
				off, ok := l.place(len(buf))
				if !ok {
					return
				}
				if !l.write(buf, off, written) {
					return
				}
				l.queued.Add(-dataBytes(part))
				l.cur.maxIndex = max(l.cur.maxIndex, part[n-1].Index)
				ops = append(ops, indexOp{l: loc{seg: l.cur, off: off, size: len(buf), first: part[0].Index, n: n}})
				lastIdx, lastTerm = part[n-1].Index, part[n-1].Term
			}
		}
		if forceSync && !l.sync {
			// An empty group may follow a batch still in the page cache.
			written[l.cur] = true
		}
		if l.sync || forceSync {
			for s := range written {
				t0 := time.Now()
				if err := syscall.Fdatasync(int(s.f.Fd())); err != nil {
					l.fatal("fsync_failed", err)
					return
				}
				if l.hooks.ObserveFsync != nil {
					l.hooks.ObserveFsync(time.Since(t0))
				}
			}
		}
		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			return
		}
		for _, op := range ops {
			if op.reset {
				l.resetTo(op.index, op.term)
			} else {
				l.addLoc(op.l)
			}
		}
		l.mu.Unlock()
		if lastIdx > 0 && l.hooks.Stable != nil {
			l.hooks.Stable(lastIdx, lastTerm)
		}
		l.mu.Lock()
		l.busy = false
		if forceSync && !l.closed {
			l.syncs[0].done <- nil
			l.syncs[0] = syncGroup{}
			l.syncs = l.syncs[1:]
		}
		l.mu.Unlock()
	}
}

type indexOp struct {
	reset       bool
	index, term uint64
	l           loc
}

func (l *Log) resetTo(index, term uint64) {
	l.locs, l.base, l.baseTerm, l.baseKnown, l.last = nil, index, term, true, index
}

// addLoc records a batch in the index of the current log: it replaces every
// entry from its first on.
func (l *Log) addLoc(nl loc) {
	f := nl.first
	k := sort.Search(len(l.locs), func(k int) bool { return l.locs[k].first >= f })
	l.locs = l.locs[:k]
	if k > 0 {
		if lc := &l.locs[k-1]; lc.first+uint64(lc.n) > f {
			lc.n = int(f - lc.first)
		}
	}
	if len(l.locs) == 0 && f != l.base+1 {
		l.base, l.baseTerm, l.baseKnown = f-1, 0, false // what preceded f was compacted
	}
	l.locs = append(l.locs, nl)
	l.last = nl.first + uint64(nl.n) - 1
}

// place returns the offset for a batch of n bytes in the current segment,
// moving to the next segment when it does not fit. It reports false if the log
// was closed while the writer waited for a segment.
func (l *Log) place(n int) (int64, bool) {
	for {
		l.mu.Lock()
		room := SegmentBytes - l.curOff
		if int64(n) <= room {
			off := l.curOff
			l.curOff += int64(n)
			l.updateRoom()
			// Ask for the next segment as soon as this one is a quarter full.
			ask := l.next == nil && off <= SegmentBytes/4 && l.curOff > SegmentBytes/4
			l.mu.Unlock()
			if ask {
				go l.preallocate()
			}
			return off, true
		}
		l.mu.Unlock()
		if err := l.rotate(); err != nil {
			if err == errClosed {
				return 0, false
			}
			l.fatal("log_rotate_failed", err)
			return 0, false
		}
	}
}

func (l *Log) write(b []byte, off int64, written map[*segment]bool) bool {
	if _, err := l.cur.f.WriteAt(b, off); err != nil {
		l.fatal("log_write_failed", err)
		return false
	}
	written[l.cur] = true
	l.appended.Add(int64(len(b)))
	return true
}

// updateRoom sets what Room reports (l.mu held): with the next segment
// preallocated, or with fullMargin left in the current one, entries are taken;
// otherwise they wait for the next segment unless the volume refused it.
func (l *Log) updateRoom() {
	room := SegmentBytes - l.curOff
	if l.next != nil {
		room += SegmentBytes
	}
	st := RoomOK
	switch {
	case room >= fullMargin:
	case l.nextFail:
		st = RoomFull
	default:
		st = RoomWait
	}
	l.room.Store(uint32(st))
}

// rotate moves to the preallocated next segment, waiting for one to exist
// (the volume may be full: preallocLoop keeps trying).
func (l *Log) rotate() error {
	for {
		l.mu.Lock()
		nf := l.next
		closed := l.closed
		l.stalled = nf == nil
		l.mu.Unlock()
		if nf != nil {
			break
		}
		if closed {
			return errClosed
		}
		l.preallocate()
		l.mu.Lock()
		nf = l.next
		l.mu.Unlock()
		if nf == nil {
			time.Sleep(50 * time.Millisecond)
		}
	}
	// The old segment must be durable before a newer one exists: recovery
	// accepts a torn tail only in the newest segment.
	if l.cur != nil {
		if err := syscall.Fdatasync(int(l.cur.f.Fd())); err != nil {
			l.fatal("fsync_failed", err)
			return errClosed
		}
	}
	l.mu.Lock()
	nf := l.next
	seq := l.nextSeq
	l.mu.Unlock()
	name := filepath.Join(l.dir, segName(seq))
	if err := os.Rename(filepath.Join(l.dir, "log-next.tmp"), name); err != nil {
		return err
	}
	if err := syncDir(l.dir); err != nil {
		return err
	}
	s := &segment{path: name, seq: seq, f: nf}
	l.mu.Lock()
	l.segs = append(l.segs, s)
	l.cur, l.curOff, l.next, l.nextSeq = s, 0, nil, seq+1
	l.bytes.Add(SegmentBytes)
	l.updateRoom()
	l.mu.Unlock()
	go l.preallocate()
	return nil
}

var preallocMu sync.Mutex

// preallocate creates the next segment ahead of time. While it is under way
// the log with little room left makes entries wait for it (RoomWait); failure
// (a full volume) leaves the log without reserve, and refuses entries when
// little room is left (RoomFull), until a later try succeeds.
func (l *Log) preallocate() {
	preallocMu.Lock()
	defer preallocMu.Unlock()
	l.mu.Lock()
	if l.next != nil || l.closed {
		l.mu.Unlock()
		return
	}
	l.mu.Unlock()
	tmp := filepath.Join(l.dir, "log-next.tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err == nil {
		err = reserveSpace(fallocate, f, SegmentBytes)
		if err == nil {
			err = f.Sync()
		}
		if err != nil {
			f.Close()
			os.Remove(tmp)
		}
	}
	l.mu.Lock()
	before := l.Room()
	if err == nil {
		l.next, l.nextFail = f, false
	} else {
		l.nextFail = true
	}
	l.updateRoom()
	changed := l.Room() != before
	l.mu.Unlock()
	if changed && l.hooks.RoomChanged != nil {
		l.hooks.RoomChanged()
	}
}

func (l *Log) preallocLoop() {
	t := time.NewTicker(l.retry)
	defer t.Stop()
	for {
		select {
		case <-t.C:
		case <-l.done: // closed, and the writer has stopped: do not wait for the next try
			return
		}
		l.mu.Lock()
		need := l.next == nil && l.curOff > SegmentBytes/4
		closed := l.closed
		l.mu.Unlock()
		if closed {
			return
		}
		if need {
			l.preallocate()
		}
	}
}

// syncLoop makes batch-mode writes durable at least every 200 ms.
func (l *Log) syncLoop() {
	for range time.Tick(200 * time.Millisecond) {
		l.mu.Lock()
		s, closed := l.cur, l.closed
		l.mu.Unlock()
		if closed {
			return
		}
		t0 := time.Now()
		if err := syscall.Fdatasync(int(s.f.Fd())); err != nil {
			l.fatal("fsync_failed", err)
			return
		}
		if l.hooks.ObserveFsync != nil {
			l.hooks.ObserveFsync(time.Since(t0))
		}
	}
}

func (l *Log) newSegment() error {
	name := filepath.Join(l.dir, segName(l.nextSeq))
	f, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if err := reserveSpace(syscall.Fallocate, f, SegmentBytes); err != nil {
		f.Close()
		os.Remove(name)
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := syncDir(l.dir); err != nil {
		return err
	}
	s := &segment{path: name, seq: l.nextSeq, f: f}
	l.segs = append(l.segs, s)
	l.cur, l.curOff = s, 0
	l.nextSeq++
	l.bytes.Add(SegmentBytes)
	l.updateRoom()
	return nil
}

// Compact deletes the oldest segments whose entries are all <= upTo and
// returns the first index the log still holds.
func (l *Log) Compact(upTo uint64) uint64 {
	l.mu.Lock()
	var drop []*segment
	for len(l.segs) > 1 && l.segs[0] != l.cur && l.segs[0].maxIndex <= upTo {
		drop = append(drop, l.segs[0])
		l.segs = l.segs[1:]
	}
	gone := map[*segment]bool{}
	for _, s := range drop {
		gone[s] = true
	}
	k := 0
	for k < len(l.locs) && gone[l.locs[k].seg] {
		k++
	}
	if k > 0 {
		l.base, l.baseKnown = l.locs[k-1].first+uint64(l.locs[k-1].n)-1, false
		l.locs = l.locs[k:]
	}
	first := l.last + 1
	if len(l.locs) > 0 {
		first = l.locs[0].first
	}
	l.mu.Unlock()
	for _, s := range drop {
		s.f.Close()
		os.Remove(s.path)
		l.bytes.Add(-SegmentBytes)
	}
	if len(drop) > 0 {
		syncDir(l.dir)
	}
	return first
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
