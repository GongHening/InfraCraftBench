// Package eventlog writes the logs that only the grader reads: the token events, the step records, the records of the
// entries of every Step, the records of the sequences, the tag names, the loads of models and adapters and the transfers of KV,
// in rotating files (the first four binary, loads and transfers text) and an append-only text file (the tag names) (formats:
// interfaces/simaccel_admin.proto), and keeps the last step records in a ring buffer.
//
// Producers append work to a list under a mutex; the list is taken over by one writer goroutine that wakes up every
// millisecond while there is traffic (a producer therefore does not have to wake another thread, which keeps the
// reply of a Step off the futex) and parks itself after 100 ms without work, so that an idle daemon uses no CPU for
// the log; the first producer after a pause wakes it. The list is bounded, in items and in bytes (maxPending, maxPendingBytes)
// and for every kind of item alike: a producer that finds it full waits until the writer has taken it (a missing log would let
// the causality check pass wrongly, and memory that grows with a flood is a way to stop the daemon). The callers of
// the sequence records, the tags and the text lines hold the device lock while they wait; that cannot deadlock, because the writer
// never takes that lock or anything else that a producer holds while it waits (it takes the list under the same mutex as the
// producers, for the time of a swap), and a writer that does not return from a write holds up the Steps anyhow. The writer flushes
// its buffers after every round, so the files are current within a few milliseconds when the grader looks; Rotate and Sync wait for
// the writer.
//
// The directory outlives the process. A daemon that starts on a directory with files in it (a restart) takes them
// over: it counts as a new incarnation (numbered in the file headers and in tags.log), numbers its files above the
// existing ones, lists the sealed files that the grader has not released yet, and never replaces a file.
//
// A write that fails (disk full, a limit on the size of a file, a directory that is gone) makes the log unhealthy: the records
// that could not be written are counted as dropped, the file in which it happened is sealed at its last complete record (a file
// without a record is removed), and Healthy is false. The log is healthy again when the writer has written something since, or a
// probe write (a small file that is created and removed, tried every 100 ms while the log is unhealthy, and by Rotate and Release)
// has worked, and in both cases the file system has room again (at least a megabyte: a write into a page that is already
// allocated says nothing about the disk). The time spent unhealthy is reported, from the earliest record that was dropped to the
// recovery, so that the grader can treat it as an error of the infrastructure.
//
// The sequence records are the only place where the tag, the seed, the sampling and the releases of a sequence are written. The
// writer therefore keeps the open records of the open sequences and writes them again, flagged as rewrites, at the start of every
// sequence file: a sequence file stands alone, and a grader that has released the files before it still knows the sequences.
package eventlog

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Record sizes and magics.
const (
	TokenRecordSize = 72 // 56 in format version 1, before the release ids
	StepRecordSize  = 152
	EntryRecordSize = 28 // 72 in format version 1, before interface 0.3 moved the fields of the sequence to the sequence records
	SeqRecordSize   = 64
	HeaderSize      = 32
	TokenMagic      = "SIMATOK1"
	StepMagic       = "SIMASTP1"
	EntryMagic      = "SIMAENT1"
	SeqMagic        = "SIMASEQ1"
	// the versions of the formats of the files
	TokenFormatVersion = 2
	StepFormatVersion  = 1
	EntryFormatVersion = 2
	SeqFormatVersion   = 1
	RingSize           = 4096
	// The bounds of the list of items that wait for the writer, after which producers wait: the items, and the bytes that they hold
	// (itemBytes), whichever is reached first. With the collector at 400% the memory of the process is about five times what the list and the
	// batch that the writer holds come to: a flood of batches of 1,024 sequences took 523 MB with 64 MiB, 291 MB with 32 MiB and 169 MB
	// with 16 MiB (which slowed the log down).
	maxPending      = 1 << 16
	maxPendingBytes = 32 << 20
	writerPeriod    = time.Millisecond
	idleRounds      = 100 // rounds without work after which the writer parks
	probePeriod     = 100 * time.Millisecond
	probeBytes      = 4096
	// A log that has been unhealthy is healthy again only when the file system has this much room: a write that falls in a page
	// that is already allocated works on a full disk.
	minRoomToRecover = 1 << 20
	// The number of the unhealthy periods that have ended and are kept for GetLogStatus.
	maxRecovered = 16
)

// Kinds of log file (the numbers of LogKind in simaccel_admin.proto).
const (
	KindTokens  = 1
	KindSteps   = 2
	KindTags    = 3
	KindEntries = 4
	KindSeqs    = 5
	KindLoads   = 6
	KindXfers   = 7
	nKinds      = 8
)

// Kinds of sequence record, and the flags of a sequence record.
const (
	SeqOpen  = 1
	SeqClose = 2
	// SeqFlagRewrite marks an open record that is not the one of the call: the writer wrote it again at the start of a sequence file,
	// with the fields of the original (its time included).
	SeqFlagRewrite = 1
)

// TokenEvent is one sampled token. ModelRelease and LoraRelease are the version ids of the model and of the adapter of the
// sequence (0: no adapter).
type TokenEvent struct {
	StepID, TProducedNs, Seq, Epoch, EntryChargedNs uint64
	PosLast, Token, TagID                           uint32
	ModelRelease, LoraRelease                       uint64
}

// EntryRecord is one entry of a completed Step (the file ent-<n>.bin; field meanings: simaccel_admin.proto, "Entry records").
type EntryRecord struct {
	StepID, Seq     uint64
	Pos, NIn, Flags uint32
}

// SeqRecord is the opening or the closing of a sequence (the file seq-<n>.bin). Kind and Flags are 16 bits wide in the file.
type SeqRecord struct {
	TNs, Seq, Epoch, Seed, ModelRelease, LoraRelease uint64
	TagID, TempBits, TopPBits, Kind, Flags           uint32
}

// StepRecord is one completed Step (field meanings: simaccel_admin.proto, "Step records").
type StepRecord struct {
	StepID, Epoch                                            uint64
	TAcceptNs, TWakeNs, TReleaseNs                           uint64
	TStepModelNs, ChargedNs                                  uint64
	LateNs, WakeLateNs                                       int64
	ComputeNs, LockWaitNs, RPCCPUNs, SpinCPUNs               uint64
	DigestBlocksHit, DigestBlocksComputed, DigestSlotsHashed uint64
	NEntries, NSampled, TablesBuilt, Flags                   uint32
	QueueWaitNs                                              uint64
}

// Tag is the name of a tag id.
type Tag struct {
	ID   uint32
	Name string
}

// File describes one log file.
type File struct {
	Name                    string
	Kind                    int
	Seq                     uint32
	Incarnation             uint32
	Bytes, Records          uint64
	Sealed                  bool
	FirstStepID, LastStepID uint64
	TFirstNs, TLastNs       uint64
}

// Span is a stretch of time, CLOCK_MONOTONIC ns.
type Span struct{ StartNs, EndNs uint64 }

// Status is a snapshot of the writer's counters.
type Status struct {
	Dir                                                    string
	Incarnation                                            uint32
	Files                                                  []File
	TokensQueued, TokensWritten, StepsQueued, StepsWritten uint64
	EntriesQueued, EntriesWritten                          uint64
	SeqsQueued, SeqsWritten                                uint64 // the records of the calls; the rewrites are not among them
	SeqsRewritten                                          uint64 // open records written again at the start of a sequence file
	Pending                                                uint32
	WriteErrors, BytesWritten                              uint64
	// health
	Healthy bool
	// UnhealthySince is the start of the current unhealthy period (CLOCK_MONOTONIC ns, 0 while healthy): the time at which the writer
	// found that it could not write or, if that is earlier, the time of the earliest record dropped in the period.
	UnhealthySince int64
	UnhealthyNs    uint64 // all the time unhealthy (the periods from their start as above), the current period included
	Episodes       uint32
	Dropped        uint64 // records that could not be written
	// The earliest and the latest time of a record that was dropped in the current unhealthy period or, while the log is healthy, in
	// the last one (0: none). Recovered holds the last unhealthy periods that have ended, oldest first.
	FirstDroppedNs, LastDroppedNs uint64
	Recovered                     []Span
	// space of the file system of the directory; FreeKnown says that it could be read
	FreeBytes, MinFreeBytes uint64
	FreeKnown               bool
	LowSpace                bool
}

type rotateReq struct{ reply chan []File }
type syncReq struct{ reply chan struct{} }

// kindSpec describes a binary file kind.
type kindSpec struct {
	kind    int
	prefix  string
	magic   string
	version uint32
	rsize   int
	stepOff int // offset of the step id in a record, -1: none
	timeOff int // offset of the time used for t_first and t_last, -1: none
}

var specs = [nKinds]kindSpec{
	KindTokens:  {KindTokens, "tok", TokenMagic, TokenFormatVersion, TokenRecordSize, 0, 8},
	KindSteps:   {KindSteps, "step", StepMagic, StepFormatVersion, StepRecordSize, 0, 32},
	KindEntries: {KindEntries, "ent", EntryMagic, EntryFormatVersion, EntryRecordSize, 0, -1},
	KindSeqs:    {KindSeqs, "seq", SeqMagic, SeqFormatVersion, SeqRecordSize, -1, 0},
}

// binKinds are the kinds of the binary files, in the order the writer seals them: the sequence records first, so that a sealed
// file of entry records is never ahead of the sequence records it refers to.
var binKinds = [...]int{KindSeqs, KindTokens, KindSteps, KindEntries}

// Writer is the log writer. A nil *Writer is a valid writer that discards everything except the ring buffer.
type Writer struct {
	dir         string
	maxFile     int64
	minFree     atomic.Uint64
	incarnation uint32
	done        chan struct{}
	now         func() int64
	onSeal      func(name string) // called after a binary file has been given its final name (tests)

	qmu          sync.Mutex
	qcond        *sync.Cond // signalled when the writer has taken the list
	pendingItems []any
	pendingBytes int // what the items of pendingItems hold, by itemBytes
	// the bounds of the list, in items and in bytes (set by open; the tests make them small)
	limitItems, limitBytes int
	closed                 bool
	ctl                    chan any      // rotate and sync requests
	kick                   chan struct{} // wakes a parked writer
	parked                 atomic.Bool   // the writer sleeps until kicked

	tokensQueued, stepsQueued, entriesQueued, seqsQueued     atomic.Uint64
	tokensWritten, stepsWritten, entriesWritten, seqsWritten atomic.Uint64
	seqsRewritten                                            atomic.Uint64
	writeErrors, bytesWritten, recordsDropped                atomic.Uint64
	pending                                                  atomic.Int64

	// health
	healthy     atomic.Bool
	hmu         sync.Mutex
	since       int64  // the start of the current unhealthy period (guarded by hmu)
	unhealthyNs int64  // the time of the periods that have ended
	episodes    uint32 // how many times the log became unhealthy
	lastProbe   int64
	openFailed  atomic.Int64 // the time at which a file could not be made (0: none); markHealthy clears it. See runner.open.
	firstDrop   int64        // the earliest and the latest time of a record dropped in the current or the last period (0: none)
	lastDrop    int64
	recovered   []Span // the periods that have ended, the last maxRecovered of them

	mu    sync.Mutex // guards ring and files
	ring  [RingSize]StepRecord
	ringN uint64 // records ever added
	files []*fileState

	// the state of the writer goroutine, set up by Open
	fileNo [nKinds]uint32 // the last file number used per kind
	tags   *os.File
	tagw   *bufio.Writer
	loads  *textLog
	xfers  *textLog
	// tags.log: its length after the last flush that worked, the bytes and the tags in the buffer since, and the tags that could not
	// be written and are written again after the recovery
	tagFlushed, tagBuf int64
	tagPend, tagRetry  []Tag
}

// fileState is a log file. A file that is being written has its handle and buffer; a sealed one is only a record.
type fileState struct {
	File
	f        *os.File
	bw       *bufio.Writer
	tmp      string
	rewrites uint64 // the records at the start of the file that are rewrites (they are in Records, not in the counters of the records written)
	unflushT uint64 // the time of the first record in the buffer since the last flush (0: none, or not known)
}

// textLog is a text file that is rotated: loads.log and xfers.log.
type textLog struct {
	kind     int
	base     string // "loads", "xfers"
	path     string // the live file
	lazy     bool   // created at the first event (xfers), so that a daemon without a fabric has no such file
	f        *os.File
	bw       *bufio.Writer
	fs       *fileState // the entry of the live file in the list of files
	bytes    int64      // size of the live file, buffered bytes included
	flushed  int64      // size after the last successful flush
	buffered uint64     // event lines in the buffer
	firstT   uint64     // the time of the first of them
}

// Open creates the writer. dir "" keeps only the ring buffer. now returns CLOCK_MONOTONIC in ns.
func Open(dir string, maxFileBytes int64, now func() int64) (*Writer, error) {
	return open(dir, maxFileBytes, now, nil)
}

// open is Open with a function that is called with the name of every binary file when it has been sealed (for the tests of the order
// in which files are sealed).
func open(dir string, maxFileBytes int64, now func() int64, onSeal func(name string)) (*Writer, error) {
	w := &Writer{dir: dir, maxFile: maxFileBytes, done: make(chan struct{}), now: now, ctl: make(chan any), kick: make(chan struct{}, 1), onSeal: onSeal,
		limitItems: maxPending, limitBytes: maxPendingBytes}
	w.qcond = sync.NewCond(&w.qmu)
	w.healthy.Store(true)
	if w.maxFile <= 0 {
		w.maxFile = 64 << 20
	}
	if dir == "" {
		close(w.done)
		return w, nil
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	sc := scanDir(dir)
	w.incarnation = max32(sc.maxInc, lastMarker(filepath.Join(dir, "tags.log"))) + 1
	w.files, w.fileNo = sc.files, sc.maxNo
	tags, err := os.OpenFile(filepath.Join(dir, "tags.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		return nil, err
	}
	// The tag ids start at 0 in every incarnation: the marker tells which names a later token file refers to. A line
	// that an earlier process left unfinished is ended first.
	if err := w.writeMarker(tags); err != nil {
		tags.Close()
		return nil, err
	}
	w.tags, w.tagw = tags, bufio.NewWriterSize(tags, 64<<10)
	if st, err := tags.Stat(); err == nil {
		w.tagFlushed = st.Size()
	}
	// loads.log and xfers.log: the same marker begins each incarnation
	w.loads = &textLog{kind: KindLoads, base: "loads", path: filepath.Join(dir, "loads.log")}
	w.xfers = &textLog{kind: KindXfers, base: "xfers", path: filepath.Join(dir, "xfers.log"), lazy: true}
	if err := w.openText(w.loads); err != nil {
		tags.Close()
		return nil, err
	}
	if _, err := os.Lstat(w.xfers.path); err == nil { // one that an earlier process left is continued
		if err := w.openText(w.xfers); err != nil {
			tags.Close()
			w.loads.f.Close()
			return nil, err
		}
	}
	go w.run()
	return w, nil
}

// writeMarker appends "# incarnation <n>" to a text file; the line that an earlier process left unfinished is ended first.
func (w *Writer) writeMarker(f *os.File) error {
	marker := fmt.Sprintf("# incarnation %d\n", w.incarnation)
	if st, err := f.Stat(); err == nil && st.Size() > 0 {
		var last [1]byte
		if rf, err := os.Open(f.Name()); err == nil {
			if _, err := rf.ReadAt(last[:], st.Size()-1); err == nil && last[0] != '\n' {
				marker = "\n" + marker
			}
			rf.Close()
		}
	}
	_, err := f.WriteString(marker)
	return err
}

// openText opens the live file of a text log (creating it) and writes the marker of this incarnation.
func (w *Writer) openText(t *textLog) error {
	f, err := os.OpenFile(t.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		return err
	}
	if err := w.writeMarker(f); err != nil {
		f.Close()
		return err
	}
	st, _ := f.Stat()
	var size int64
	if st != nil {
		size = st.Size()
	}
	d := describeText(filepath.Dir(t.path), filepath.Base(t.path), t.kind, 0)
	d.Sealed, d.Incarnation = false, w.incarnation
	t.f, t.bw = f, bufio.NewWriterSize(f, 64<<10)
	t.bytes, t.flushed, t.buffered = size, size, 0
	t.fs = &fileState{File: d}
	t.fs.Bytes = uint64(size)
	w.mu.Lock()
	w.files = append(w.files, t.fs)
	w.mu.Unlock()
	return nil
}

func max32(a, b uint32) uint32 {
	if a > b {
		return a
	}
	return b
}

func (w *Writer) enabled() bool { return w != nil && w.dir != "" }

// Enabled reports whether the writer writes files (a nil writer, or one without a directory, does not).
func (w *Writer) Enabled() bool { return w.enabled() }

// SetMinFreeBytes sets the water mark of Status.LowSpace.
func (w *Writer) SetMinFreeBytes(n uint64) {
	if w != nil {
		w.minFree.Store(n)
	}
}

// SetQueueLimits sets the bounds of the list of items that wait for the writer: the number of items and the bytes that they hold
// (the defaults are maxPending and maxPendingBytes; a value below 1 keeps the default). A producer that finds the list full waits. The
// tests make the bounds small.
func (w *Writer) SetQueueLimits(items, bytes int) {
	if !w.enabled() {
		return
	}
	if items < 1 {
		items = maxPending
	}
	if bytes < 1 {
		bytes = maxPendingBytes
	}
	w.qmu.Lock()
	w.limitItems, w.limitBytes = items, bytes
	w.qmu.Unlock()
}

// Incarnation returns the number of this daemon process in the directory's history (1 for the first, 0 without files).
func (w *Writer) Incarnation() uint32 {
	if !w.enabled() {
		return 0
	}
	return w.incarnation
}

// Tokens hands a batch of token events to the writer (the batch must not be reused by the caller).
func (w *Writer) Tokens(b []TokenEvent) {
	if w == nil || len(b) == 0 {
		return
	}
	w.tokensQueued.Add(uint64(len(b)))
	if !w.enabled() {
		return
	}
	w.push(b)
}

// Step records a completed Step.
func (w *Writer) Step(r StepRecord) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.ring[w.ringN%RingSize] = r
	w.ringN++
	w.mu.Unlock()
	w.stepsQueued.Add(1)
	if w.enabled() {
		w.push(r)
	}
}

// Entries hands a batch of entry records (the entries of one completed Step) to the writer; the batch must not be reused.
func (w *Writer) Entries(b []EntryRecord) {
	if w == nil || len(b) == 0 {
		return
	}
	w.entriesQueued.Add(uint64(len(b)))
	if !w.enabled() {
		return
	}
	w.push(b)
}

// stepItem is what one completed Step hands to the writer: its token events, the records of its entries and its step record. They
// are one item of the queue, so that Rotate cannot put them into different sets of files.
type stepItem struct {
	events  []TokenEvent
	entries []EntryRecord
	rec     StepRecord
}

// PushStep records a completed Step: the token events, the records of the entries and the step record go to the writer together
// (a Rotate that comes while the Step is handed over cannot split them), and the step record goes into the ring. The slices must
// not be reused by the caller.
func (w *Writer) PushStep(events []TokenEvent, entries []EntryRecord, rec StepRecord) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.ring[w.ringN%RingSize] = rec
	w.ringN++
	w.mu.Unlock()
	w.tokensQueued.Add(uint64(len(events)))
	w.entriesQueued.Add(uint64(len(entries)))
	w.stepsQueued.Add(1)
	if w.enabled() {
		w.push(stepItem{events, entries, rec})
	}
}

// seqsReset is the item that tells the writer that every sequence is closed (a Reset, a fault or a Wipe closes them without a
// record): the open records that it keeps for the rewrites are forgotten.
type seqsReset struct{}

// SeqsReset tells the writer that every sequence is closed. It is queued with the sequence records, in order. It is a control item
// and not data, and it does not wait for room in the list (a Reset must not wait for the log); several in a row are one, so that
// their number is bounded by the number of the other items.
func (w *Writer) SeqsReset() {
	if !w.enabled() {
		return
	}
	w.qmu.Lock()
	if n := len(w.pendingItems); n == 0 || !isSeqsReset(w.pendingItems[n-1]) {
		w.pendingItems = append(w.pendingItems, seqsReset{})
		w.pending.Add(1)
	}
	w.qmu.Unlock()
	if w.parked.Load() {
		w.wake()
	}
}

func isSeqsReset(it any) bool {
	_, ok := it.(seqsReset)
	return ok
}

// Seqs hands sequence records to the writer (the batch must not be reused by the caller). Like every item it waits when the list is
// full (see push); the caller (OpenSeq, CloseSeq) holds the device lock then. A call carries as many records as it has sequences.
func (w *Writer) Seqs(b []SeqRecord) {
	if w == nil || len(b) == 0 {
		return
	}
	w.seqsQueued.Add(uint64(len(b)))
	if !w.enabled() {
		return
	}
	w.push(b)
}

// LoadLine is one line of loads.log, without the line end.
type LoadLine string

// XferLine is one line of xfers.log, without the line end.
type XferLine string

// LoadEvent appends a line to loads.log: t_ns, event, kind, release, handle, epoch and a detail of key=value pairs
// (see interfaces/simaccel_admin.proto, "Loads"). Like every item it waits when the list is full (the caller holds the device lock).
func (w *Writer) LoadEvent(tNs int64, event, kind, release string, handle uint32, epoch uint64, detail string) {
	if !w.enabled() {
		return
	}
	w.push(LoadLine(fmt.Sprintf("%d\t%s\t%s\t%s\t%d\t%d\t%s", tNs, event, kind, release, handle, epoch, detail)))
}

// XferEvent appends a line to xfers.log: t_ns, event (export, import, release), export id, epoch and a detail of key=value pairs
// (see interfaces/simaccel_admin.proto, "Transfers"). Like every item it waits when the list is full.
func (w *Writer) XferEvent(tNs int64, event string, exportID, epoch uint64, detail string) {
	if !w.enabled() {
		return
	}
	w.push(XferLine(fmt.Sprintf("%d\t%s\t%d\t%d\t%s", tNs, event, exportID, epoch, detail)))
}

// TagDef records the name of a tag id (before the first event that uses it).
func (w *Writer) TagDef(id uint32, name string) { w.Tags([]Tag{{id, name}}) }

// Tags records the names of tag ids (before the first event that uses them); the batch must not be reused. Like every item it waits
// when the list is full; the caller (OpenSeq) holds the device lock then.
func (w *Writer) Tags(b []Tag) {
	if !w.enabled() || len(b) == 0 {
		return
	}
	w.push(b)
}

// Recent returns the step records with StepID > after, oldest first, at most limit; truncated reports that
// records after `after` have left the ring (the oldest record in the ring is more than one step after `after`).
func (w *Writer) Recent(after uint64, limit int) (recs []StepRecord, truncated bool) {
	if w == nil {
		return nil, false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	n := w.ringN
	lo := uint64(0)
	if n > RingSize {
		lo = n - RingSize
	}
	for i := lo; i < n; i++ {
		r := w.ring[i%RingSize]
		if r.StepID > after {
			if len(recs) == 0 && lo > 0 && r.StepID > after+1 {
				truncated = true
			}
			recs = append(recs, r)
			if limit > 0 && len(recs) >= limit {
				break
			}
		}
	}
	return recs, truncated
}

// Rotate waits until everything handed over so far has been written, seals the files being written and returns
// them (new files are opened by the next record). A log that is unhealthy tries to recover first.
func (w *Writer) Rotate() []File {
	if !w.enabled() {
		return nil
	}
	rq := rotateReq{reply: make(chan []File, 1)}
	select {
	case w.ctl <- rq:
		return <-rq.reply
	case <-w.done:
		return nil
	}
}

// Sync waits until everything handed over so far has been written and flushed.
func (w *Writer) Sync() {
	if !w.enabled() {
		return
	}
	sq := syncReq{reply: make(chan struct{}, 1)}
	select {
	case w.ctl <- sq:
		<-sq.reply
	case <-w.done:
	}
}

// Status returns the counters and the files.
func (w *Writer) Status() Status {
	st := Status{Healthy: true}
	if w == nil {
		return st
	}
	st.Dir = w.dir
	st.Incarnation = w.Incarnation()
	st.TokensQueued, st.TokensWritten = w.tokensQueued.Load(), w.tokensWritten.Load()
	st.StepsQueued, st.StepsWritten = w.stepsQueued.Load(), w.stepsWritten.Load()
	st.EntriesQueued, st.EntriesWritten = w.entriesQueued.Load(), w.entriesWritten.Load()
	st.SeqsQueued, st.SeqsWritten, st.SeqsRewritten = w.seqsQueued.Load(), w.seqsWritten.Load(), w.seqsRewritten.Load()
	st.Pending = uint32(max64(0, w.pending.Load()))
	st.WriteErrors, st.BytesWritten, st.Dropped = w.writeErrors.Load(), w.bytesWritten.Load(), w.recordsDropped.Load()
	w.hmu.Lock()
	st.Healthy, st.Episodes = w.healthy.Load(), w.episodes
	if !st.Healthy {
		st.UnhealthySince = w.since
	}
	total := w.unhealthyNs
	if !st.Healthy && w.now != nil {
		total += w.now() - w.since
	}
	st.UnhealthyNs = uint64(max64(0, total))
	st.FirstDroppedNs, st.LastDroppedNs = uint64(max64(0, w.firstDrop)), uint64(max64(0, w.lastDrop))
	st.Recovered = append([]Span(nil), w.recovered...)
	w.hmu.Unlock()
	if w.enabled() {
		st.Files = w.listFiles()
		if free, ok := w.freeBytes(); ok {
			st.FreeBytes, st.FreeKnown = free, true
		}
		st.MinFreeBytes = w.minFree.Load()
		// no figure is no statement: a file system that cannot be read is not called low, one with nothing left is
		st.LowSpace = st.FreeKnown && st.FreeBytes < st.MinFreeBytes
	}
	return st
}

// freeBytes is what the file system of the directory has left for the daemon; ok is false if it cannot be read.
func (w *Writer) freeBytes() (free uint64, ok bool) {
	var fs unix.Statfs_t
	if unix.Statfs(w.dir, &fs) != nil {
		return 0, false
	}
	return fs.Bavail * uint64(fs.Bsize), true
}

// roomToRecover reports whether the file system has the room (a megabyte) that a log needs to be called healthy again. If the
// file system cannot be read the writes are the only evidence there is.
func (w *Writer) roomToRecover() bool {
	free, ok := w.freeBytes()
	return !ok || free >= minRoomToRecover
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// written is the counter of the records of a kind that have been written.
func (w *Writer) written(kind int) *atomic.Uint64 {
	switch kind {
	case KindSteps:
		return &w.stepsWritten
	case KindEntries:
		return &w.entriesWritten
	case KindSeqs:
		return &w.seqsWritten
	}
	return &w.tokensWritten
}

// Healthy reports whether the log can be written.
func (w *Writer) Healthy() bool { return w == nil || w.healthy.Load() }

// markUnhealthy notes a failed write.
func (w *Writer) markUnhealthy() {
	w.hmu.Lock()
	if w.healthy.Load() {
		w.healthy.Store(false)
		w.since = w.now()
		w.episodes++
		w.firstDrop, w.lastDrop = 0, 0 // the records dropped in this period are noted from here on
	}
	w.hmu.Unlock()
}

// markHealthy ends an unhealthy period.
func (w *Writer) markHealthy() {
	w.hmu.Lock()
	if !w.healthy.Load() {
		end := w.now()
		w.unhealthyNs += end - w.since
		if len(w.recovered) == maxRecovered {
			copy(w.recovered, w.recovered[1:])
			w.recovered = w.recovered[:maxRecovered-1]
		}
		w.recovered = append(w.recovered, Span{uint64(max64(0, w.since)), uint64(max64(0, end))})
		w.since = 0
		w.healthy.Store(true)
	}
	w.hmu.Unlock()
	w.openFailed.Store(0)
}

// noteDropped counts records that could not be written. t is the time of the earliest of them (0: not known, the time is now). The
// unhealthy period reaches back to that time: the Step whose records were lost had already been answered when the writer found
// that it could not write.
func (w *Writer) noteDropped(n uint64, t uint64) {
	if n == 0 {
		return
	}
	w.recordsDropped.Add(n)
	w.hmu.Lock()
	ti := int64(t)
	if t == 0 || ti <= 0 {
		ti = w.now()
	}
	if w.firstDrop == 0 || ti < w.firstDrop {
		w.firstDrop = ti
	}
	if ti > w.lastDrop {
		w.lastDrop = ti
	}
	if !w.healthy.Load() && ti < w.since {
		w.since = ti
	}
	w.hmu.Unlock()
}

// noteError counts a failed write.
func (w *Writer) noteError() {
	w.writeErrors.Add(1)
	w.markUnhealthy()
}

// probe tries a small write in the directory; if it works, and the file system has room (a write into a page that is already
// allocated works on a full disk), the log is healthy again. It is safe from any goroutine.
func (w *Writer) probe() bool {
	if !w.enabled() {
		return true
	}
	path := filepath.Join(w.dir, ".probe")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return false
	}
	_, werr := f.Write(make([]byte, probeBytes))
	serr := f.Sync()
	cerr := f.Close()
	rerr := os.Remove(path)
	if werr != nil || serr != nil || cerr != nil || rerr != nil || !w.roomToRecover() {
		return false
	}
	w.markHealthy()
	return true
}

// Release deletes sealed files that the grader has taken away, and forgets them. A log that is unhealthy tries to recover
// afterwards: the files may have freed the space it needed.
func (w *Writer) Release(names []string) (released int, ignored []string) {
	if !w.enabled() {
		return 0, names
	}
	known := map[string]bool{}
	for _, f := range w.listFiles() {
		if f.Sealed {
			known[f.Name] = true
		}
	}
	gone := map[string]bool{}
	for _, n := range names {
		if known[n] && filepath.Base(n) == n && n != "tags.log" {
			if err := os.Remove(filepath.Join(w.dir, n)); err == nil {
				released++
				gone[n] = true
				continue
			}
		}
		ignored = append(ignored, n)
	}
	if len(gone) > 0 {
		w.mu.Lock()
		kept := w.files[:0]
		for _, f := range w.files {
			if !(f.Sealed && gone[f.Name]) {
				kept = append(kept, f)
			}
		}
		for i := len(kept); i < len(w.files); i++ {
			w.files[i] = nil
		}
		w.files = kept
		w.mu.Unlock()
	}
	if !w.Healthy() {
		w.probe()
	}
	return
}

// Close writes what is pending and seals the files.
func (w *Writer) Close() {
	if w == nil {
		return
	}
	if w.enabled() {
		w.qmu.Lock()
		w.closed = true
		w.qcond.Broadcast() // the producers that wait for room do not wait for ever
		w.qmu.Unlock()
		w.wake()
		<-w.done
	}
}

// push hands an item to the writer; it waits if the writer is far behind: while the list holds limitItems items (maxPending), or
// while the bytes of its items and of this one would pass limitBytes (maxPendingBytes). An item is always taken into an empty list, however
// large. The wait ends when the writer has taken the list, or when the writer is closed (the item is then queued all the same).
func (w *Writer) push(it any) {
	size := itemBytes(it)
	w.qmu.Lock()
	for (len(w.pendingItems) >= w.limitItems || (len(w.pendingItems) > 0 && w.pendingBytes+size > w.limitBytes)) && !w.closed {
		w.qcond.Wait()
	}
	w.pendingItems = append(w.pendingItems, it)
	w.pendingBytes += size
	w.pending.Add(1)
	w.qmu.Unlock()
	if w.parked.Load() {
		w.wake()
	}
}

// itemOverhead is what an item costs besides its data: the interface value, the slice header, the pointer in the list.
const itemOverhead = 64

// itemBytes is what an item of the list holds in memory, near enough for the bound: the elements of its slices (a Step item: all
// three of its kinds), the text of a line, the names of tags, and itemOverhead.
func itemBytes(it any) int {
	switch v := it.(type) {
	case stepItem:
		return itemOverhead + len(v.events)*int(unsafe.Sizeof(TokenEvent{})) + len(v.entries)*int(unsafe.Sizeof(EntryRecord{})) +
			int(unsafe.Sizeof(StepRecord{}))
	case []TokenEvent:
		return itemOverhead + len(v)*int(unsafe.Sizeof(TokenEvent{}))
	case []EntryRecord:
		return itemOverhead + len(v)*int(unsafe.Sizeof(EntryRecord{}))
	case []SeqRecord:
		return itemOverhead + len(v)*int(unsafe.Sizeof(SeqRecord{}))
	case StepRecord:
		return itemOverhead + int(unsafe.Sizeof(StepRecord{}))
	case LoadLine:
		return itemOverhead + len(v)
	case XferLine:
		return itemOverhead + len(v)
	case []Tag:
		n := itemOverhead
		for i := range v {
			n += int(unsafe.Sizeof(Tag{})) + len(v[i].Name)
		}
		return n
	}
	return itemOverhead
}

// wake kicks a parked writer (a kick that finds the writer running is harmless).
func (w *Writer) wake() {
	select {
	case w.kick <- struct{}{}:
	default:
	}
}

// ---------------------------------------------------------------------------------------------------------------
// The files of the directory

var (
	logFileRe  = regexp.MustCompile(`^(tok|step|ent|seq)-([0-9]{6,9})\.bin(\.part|\.orphan(\.[0-9]+)?)?$`)
	textFileRe = regexp.MustCompile(`^(loads|xfers)-([0-9]{6,9})\.log$`)
)

type dirScan struct {
	files  []*fileState
	maxNo  [nKinds]uint32
	maxInc uint32
}

// renameNoReplace renames a file and fails if the new name exists (a log file is never replaced).
func renameNoReplace(oldp, newp string) error {
	err := unix.Renameat2(unix.AT_FDCWD, oldp, unix.AT_FDCWD, newp, unix.RENAME_NOREPLACE)
	switch err {
	case nil:
		return nil
	case unix.EINVAL, unix.ENOSYS, unix.ENOTSUP:
		// the kernel or the file system does not know the flag: check, then rename
		if _, e := os.Lstat(newp); e == nil {
			return &os.LinkError{Op: "rename", Old: oldp, New: newp, Err: syscall.EEXIST}
		}
		return os.Rename(oldp, newp)
	}
	return &os.LinkError{Op: "rename", Old: oldp, New: newp, Err: err}
}

// scanDir finds what an earlier process left: unsealed files are kept as .orphan, sealed files and orphans are
// described so that they can be listed and released, and the highest numbers are noted.
func scanDir(dir string) dirScan {
	var sc dirScan
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if !e.Type().IsRegular() {
			continue
		}
		if m := textFileRe.FindStringSubmatch(e.Name()); m != nil {
			seq64, err := strconv.ParseUint(m[2], 10, 32)
			if err != nil {
				continue
			}
			kind := KindLoads
			if m[1] == "xfers" {
				kind = KindXfers
			}
			if uint32(seq64) > sc.maxNo[kind] {
				sc.maxNo[kind] = uint32(seq64)
			}
			f := describeText(dir, e.Name(), kind, uint32(seq64))
			sc.maxInc = max32(sc.maxInc, f.Incarnation)
			sc.files = append(sc.files, &fileState{File: f})
			continue
		}
		m := logFileRe.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		seq64, err := strconv.ParseUint(m[2], 10, 32)
		if err != nil {
			continue
		}
		seq := uint32(seq64)
		name := e.Name()
		kind := kindOfPrefix(m[1])
		if m[3] == ".part" {
			base := strings.TrimSuffix(name, ".part") + ".orphan"
			cand := base
			for i := 1; ; i++ {
				err := renameNoReplace(filepath.Join(dir, name), filepath.Join(dir, cand))
				if err == nil {
					name = cand
					break
				}
				if !errors.Is(err, syscall.EEXIST) || i > 100 {
					name = ""
					break
				}
				cand = fmt.Sprintf("%s.%d", base, i)
			}
			if name == "" {
				continue
			}
		}
		if seq > sc.maxNo[kind] {
			sc.maxNo[kind] = seq
		}
		f := describeFile(dir, name, kind, seq)
		sc.maxInc = max32(sc.maxInc, f.Incarnation)
		sc.files = append(sc.files, &fileState{File: f})
	}
	sortFiles(sc.files)
	return sc
}

func kindOfPrefix(p string) int {
	switch p {
	case "step":
		return KindSteps
	case "ent":
		return KindEntries
	case "seq":
		return KindSeqs
	}
	return KindTokens
}

func sortFiles(fs []*fileState) {
	sort.Slice(fs, func(i, j int) bool {
		a, b := fs[i], fs[j]
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		if a.Seq != b.Seq {
			return a.Seq < b.Seq
		}
		return a.Name < b.Name
	})
}

// describeFile reads the header and the first and last record of a binary log file of an earlier process.
func describeFile(dir, name string, kind int, seq uint32) File {
	f := File{Name: name, Kind: kind, Seq: seq, Sealed: true}
	sp := specs[kind]
	rsize := int64(sp.rsize)
	fh, err := os.Open(filepath.Join(dir, name))
	if err != nil {
		return f
	}
	defer fh.Close()
	st, err := fh.Stat()
	if err != nil {
		return f
	}
	size := st.Size()
	f.Bytes = uint64(size)
	var h [HeaderSize]byte
	if _, err := fh.ReadAt(h[:], 0); err != nil || (string(h[:8]) != TokenMagic && string(h[:8]) != StepMagic && string(h[:8]) != EntryMagic &&
		string(h[:8]) != SeqMagic) {
		return f
	}
	f.Incarnation = binary.LittleEndian.Uint32(h[20:])
	if hs := int64(binary.LittleEndian.Uint32(h[12:])); hs >= 24 && hs <= 4096 && kind != KindSteps {
		rsize = hs // a file of an earlier format (56-byte token records, 72-byte entry records) says its own record size
	}
	n := (size - HeaderSize) / rsize
	if n <= 0 {
		return f
	}
	f.Records = uint64(n)
	var rec [4096]byte
	read := func(i int64) bool { _, err := fh.ReadAt(rec[:rsize], HeaderSize+i*rsize); return err == nil }
	// the step id and the time are at the offsets of the current format; a file of an earlier entry format has other fields
	old := kind == KindEntries && rsize != EntryRecordSize
	if read(0) {
		if sp.stepOff >= 0 {
			f.FirstStepID = binary.LittleEndian.Uint64(rec[sp.stepOff:])
		}
		if sp.timeOff >= 0 && !old {
			f.TFirstNs = binary.LittleEndian.Uint64(rec[sp.timeOff:])
		}
	}
	if read(n - 1) {
		if sp.stepOff >= 0 {
			f.LastStepID = binary.LittleEndian.Uint64(rec[sp.stepOff:])
		}
		if sp.timeOff >= 0 && !old {
			f.TLastNs = binary.LittleEndian.Uint64(rec[sp.timeOff:])
		}
	}
	if old && kind == KindEntries { // the entry records of format 1 carry the end of their Step at byte 32
		if read(0) {
			f.TFirstNs = binary.LittleEndian.Uint64(rec[32:])
		}
		if read(n - 1) {
			f.TLastNs = binary.LittleEndian.Uint64(rec[32:])
		}
	}
	return f
}

// describeText reads a text log: the event lines (not the '#' lines), the times of the first and the last, and the highest
// incarnation named by its markers.
func describeText(dir, name string, kind int, seq uint32) File {
	f := File{Name: name, Kind: kind, Seq: seq, Sealed: true}
	fh, err := os.Open(filepath.Join(dir, name))
	if err != nil {
		return f
	}
	defer fh.Close()
	if st, err := fh.Stat(); err == nil {
		f.Bytes = uint64(st.Size())
	}
	sc := bufio.NewScanner(fh)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for sc.Scan() {
		ln := sc.Bytes()
		if len(ln) == 0 {
			continue
		}
		if ln[0] == '#' {
			var n uint32
			if _, err := fmt.Sscanf(string(ln), "# incarnation %d", &n); err == nil && n > f.Incarnation {
				f.Incarnation = n
			}
			continue
		}
		t, _, _ := bytes.Cut(ln, []byte{'\t'})
		if v, err := strconv.ParseInt(string(t), 10, 64); err == nil && v >= 0 {
			if f.Records == 0 {
				f.TFirstNs = uint64(v)
			}
			f.TLastNs = uint64(v)
		}
		f.Records++
	}
	return f
}

// lastMarker returns the highest incarnation number that the marker lines of tags.log name (0 if none).
func lastMarker(path string) uint32 {
	f, err := os.Open(path)
	if err != nil {
		return 0
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	var best uint32
	for sc.Scan() {
		if ln := sc.Bytes(); len(ln) > 0 && ln[0] == '#' {
			var n uint32
			if _, err := fmt.Sscanf(string(ln), "# incarnation %d", &n); err == nil && n > best {
				best = n
			}
		}
	}
	return best
}

// ---------------------------------------------------------------------------------------------------------------
// The writer goroutine

// runner is the state of the writer goroutine.
type runner struct {
	w        *Writer
	cur      [nKinds]*fileState
	buf      []byte
	okRound  bool // a write worked in this round
	badRound bool // a write failed in this round
	// The open records of the sequences that are open, by handle, as the calls went through the queue (a record that could not be
	// written is in it all the same). A sequence file starts with them.
	openSeqs map[uint64]SeqRecord
	closing  bool // the writer is being closed: no sequence file is started for a set of files that will not come
}

// open opens the next file of a kind and writes its header to the disk (so that a file on the disk has a header, or is removed);
// nil if it cannot be made, and the failure is noted. A failure is remembered: for as long as a probe period (or until the log is
// healthy again, whichever is first) the next files are not tried, the records that would go into them are dropped at once. Making
// a file and finding that it cannot be written, for every item of a backlog, cost a core while the disk was full (about ten system
// calls an item, 25 to 80 microseconds).
func (r *runner) open(kind int) *fileState {
	w, sp := r.w, specs[kind]
	if t := w.openFailed.Load(); t != 0 && w.now()-t < int64(probePeriod) {
		r.badRound = true // the same as an attempt that failed, without the attempt
		return nil
	}
	for tries := 0; tries < 1000; tries++ {
		w.fileNo[kind]++
		name := fmt.Sprintf("%s-%06d.bin", sp.prefix, w.fileNo[kind])
		// a name that is taken (by a file this process did not make) is skipped, never reused
		if _, err := os.Lstat(filepath.Join(w.dir, name)); err == nil {
			continue
		}
		tmp := filepath.Join(w.dir, name+".part")
		f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
		if errors.Is(err, os.ErrExist) {
			continue
		}
		if err != nil {
			w.fileNo[kind]--
			w.noteError()
			w.openFailed.Store(w.now())
			r.badRound = true
			return nil
		}
		var h [HeaderSize]byte
		copy(h[:8], sp.magic)
		binary.LittleEndian.PutUint32(h[8:], sp.version)
		binary.LittleEndian.PutUint32(h[12:], uint32(sp.rsize))
		binary.LittleEndian.PutUint32(h[16:], w.fileNo[kind])
		binary.LittleEndian.PutUint32(h[20:], w.incarnation)
		binary.LittleEndian.PutUint64(h[24:], uint64(w.now()))
		if _, err := f.Write(h[:]); err != nil {
			// no header on the disk: there is no file (a file of 0 bytes, or of a torn header, is not sealed and listed)
			_ = f.Close()
			_ = os.Remove(tmp)
			w.fileNo[kind]--
			w.noteError()
			w.openFailed.Store(w.now())
			r.badRound = true
			return nil
		}
		fs := &fileState{File: File{Name: name, Kind: kind, Seq: w.fileNo[kind], Incarnation: w.incarnation, Bytes: HeaderSize}, f: f,
			bw: bufio.NewWriterSize(f, 256<<10), tmp: tmp}
		w.mu.Lock()
		w.files = append(w.files, fs)
		w.mu.Unlock()
		return fs
	}
	w.noteError()
	r.badRound = true
	return nil
}

// forget takes a file that has been removed out of the list of files.
func (w *Writer) forget(s *fileState) {
	w.mu.Lock()
	for i, f := range w.files {
		if f == s {
			w.files = append(w.files[:i], w.files[i+1:]...)
			break
		}
	}
	w.mu.Unlock()
}

// seal ends the file of a kind: what is buffered is written, the file gets its final name. It returns the file's description (nil
// if there was no file, or if a write failed and the file held no record, so that it was removed).
func (r *runner) seal(kind int) *File {
	w := r.w
	s := r.cur[kind]
	if s == nil {
		return nil
	}
	r.cur[kind] = nil
	failed := false
	if err := s.bw.Flush(); err != nil {
		w.noteError()
		r.badRound = true
		failed = true
	}
	if !failed {
		if err := s.f.Sync(); err != nil {
			w.noteError()
			r.badRound = true
			failed = true
		}
	}
	if failed && r.repair(s) {
		return nil
	}
	s.unflushT = 0
	_ = s.f.Close()
	final := filepath.Join(w.dir, s.Name)
	if err := renameNoReplace(s.tmp, final); err != nil {
		// the final name appeared meanwhile: keep the data under another name and fail loudly
		w.noteError()
		r.badRound = true
		if err2 := renameNoReplace(s.tmp, final+".orphan"); err2 != nil {
			w.noteDropped(s.Records-s.rewrites, s.TFirstNs) // the file cannot be given a name: what it holds is lost
		}
	}
	w.mu.Lock()
	s.Sealed = true
	s.f, s.bw, s.tmp = nil, nil, "" // a sealed file keeps no handle and no 256 KiB buffer
	w.mu.Unlock()
	if w.onSeal != nil {
		w.onSeal(s.Name)
	}
	f := s.File
	return &f
}

// repair cuts a file whose write failed back to its last whole record: a record that is half on the disk is no record, and what
// was buffered and never reached the disk is lost. Those records were counted as written when they went into the buffer; they are
// counted as dropped instead (the rewrites at the start of a sequence file are in neither count). A file with no record on the disk
// is removed (it is closed and gone, true is returned): there is nothing to seal, and a file that is cut to its header, or to
// nothing, must not be listed as a sealed one. The file is never made longer.
func (r *runner) repair(s *fileState) (removed bool) {
	w := r.w
	rsize := int64(specs[s.Kind].rsize)
	var size int64
	if st, err := s.f.Stat(); err == nil {
		size = st.Size()
	}
	var onDisk int64
	if size >= HeaderSize {
		onDisk = (size - HeaderSize) / rsize
	}
	counted := int64(s.Records) - int64(s.rewrites) // the records that went into the counters of the records written
	kept := onDisk - int64(s.rewrites)
	if kept < 0 {
		kept = 0
	}
	if lost := counted - kept; lost > 0 {
		w.noteDropped(uint64(lost), s.unflushT)
		w.written(s.Kind).Add(^uint64(lost - 1))
		w.bytesWritten.Add(^uint64(lost*rsize - 1))
	}
	s.unflushT = 0
	if onDisk == 0 {
		_ = s.f.Close()
		_ = os.Remove(s.tmp)
		w.forget(s)
		if w.fileNo[s.Kind] == s.Seq { // nothing was made after it: the number is free again
			w.fileNo[s.Kind]--
		}
		r.cur[s.Kind] = nil
		return true
	}
	cut := HeaderSize + onDisk*rsize
	if size > cut {
		_ = s.f.Truncate(cut)
	}
	w.mu.Lock()
	s.Records, s.Bytes = uint64(onDisk), uint64(cut)
	if s.rewrites > s.Records {
		s.rewrites = s.Records
	}
	w.mu.Unlock()
	return false
}

// broken ends a file of a kind that could not be written to. A batch of records was being written (chunk: the records whose write
// failed, rest: those of the batch after them, which were not tried); of the records of the chunk, those that reached the disk
// before the failure are in the file and count as written, all the others count as dropped, t being the time of the first of
// them. The next record opens another file.
func (r *runner) broken(kind int, chunk, rest, t uint64) {
	w := r.w
	w.noteError()
	r.badRound = true
	s := r.cur[kind]
	if s == nil {
		w.noteDropped(chunk+rest, t)
		return
	}
	before := s.Records
	removed := r.repair(s)
	var landed uint64
	if !removed && s.Records > before {
		landed = min64u(s.Records-before, chunk)
		w.written(kind).Add(landed)
		w.bytesWritten.Add(landed * uint64(specs[kind].rsize))
	}
	w.noteDropped(chunk-landed+rest, t)
	if !removed {
		r.sealQuiet(kind)
	}
}

// sealQuiet seals a file that is broken: no more flush attempts (the buffer is dropped), a rename if the file system allows.
func (r *runner) sealQuiet(kind int) {
	w := r.w
	s := r.cur[kind]
	if s == nil {
		return
	}
	r.cur[kind] = nil
	_ = s.f.Close()
	if err := renameNoReplace(s.tmp, filepath.Join(w.dir, s.Name)); err != nil {
		_ = renameNoReplace(s.tmp, filepath.Join(w.dir, s.Name)+".orphan")
	}
	w.mu.Lock()
	s.Sealed = true
	s.f, s.bw, s.tmp = nil, nil, ""
	w.mu.Unlock()
}

// putBin writes n records (already encoded in buf) to the file of a kind, opening and sealing files as the size limit says; the
// callers give the first and last step id and time of the records for the description of the file, and dropT, the time of the
// first record or of the Step it belongs to, for the account of the records that could not be written. It is not for the sequence
// records (putSeqs).
func (r *runner) putBin(kind int, buf []byte, n int, firstStep, lastStep, firstT, lastT, dropT uint64, written *atomic.Uint64) {
	w, sp := r.w, specs[kind]
	rsize := sp.rsize
	if dropT == 0 {
		dropT = uint64(w.now())
	}
	for off := 0; off < n; {
		fs := r.cur[kind]
		if fs == nil {
			if fs = r.open(kind); fs == nil {
				w.noteDropped(uint64(n-off), dropT)
				return
			}
			r.cur[kind] = fs
		}
		// as many records as fit below the size limit (at least one)
		room := int((w.maxFile - int64(fs.Bytes)) / int64(rsize))
		if room < 1 {
			room = 1
		}
		k := n - off
		if k > room {
			k = room
		}
		chunk := buf[off*rsize : (off+k)*rsize]
		if _, err := fs.bw.Write(chunk); err != nil {
			r.broken(kind, uint64(k), uint64(n-off-k), dropT)
			return
		}
		if fs.unflushT == 0 {
			fs.unflushT = dropT
		}
		w.mu.Lock()
		if fs.Records == 0 {
			fs.FirstStepID, fs.TFirstNs = firstStep, firstT
		}
		fs.Records += uint64(k)
		fs.Bytes += uint64(k * rsize)
		fs.LastStepID, fs.TLastNs = lastStep, lastT
		w.mu.Unlock()
		written.Add(uint64(k))
		w.bytesWritten.Add(uint64(k * rsize))
		r.okRound = true
		off += k
		if int64(fs.Bytes) >= w.maxFile {
			if kind == KindEntries {
				r.seal(KindSeqs) // the sequence records that precede these entries are sealed first
			}
			r.seal(kind)
		}
	}
}

// track brings the table of the open sequences up to date with records that have gone through the queue (written or not).
func (r *runner) track(recs []SeqRecord) {
	for i := range recs {
		switch q := recs[i]; q.Kind {
		case SeqOpen:
			if r.openSeqs == nil {
				r.openSeqs = map[uint64]SeqRecord{}
			}
			q.Flags &^= SeqFlagRewrite
			r.openSeqs[q.Seq] = q
		case SeqClose:
			delete(r.openSeqs, q.Seq)
		}
	}
}

// rewrites returns the open records of the open sequences as they are written at the start of a sequence file: the fields of the
// original, the time included, and the rewrite flag, in the order of the opens.
func (r *runner) rewrites() []SeqRecord {
	out := make([]SeqRecord, 0, len(r.openSeqs))
	for _, q := range r.openSeqs {
		q.Flags |= SeqFlagRewrite
		out = append(out, q)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].TNs != out[j].TNs {
			return out[i].TNs < out[j].TNs
		}
		return out[i].Seq < out[j].Seq
	})
	return out
}

// openSeqFile starts a sequence file: the header, then the open record of every sequence that is open, flagged as a rewrite, so that
// the file stands alone. nil if the file cannot be made or written.
func (r *runner) openSeqFile() *fileState {
	w := r.w
	fs := r.open(KindSeqs)
	if fs == nil {
		return nil
	}
	r.cur[KindSeqs] = fs
	if len(r.openSeqs) == 0 {
		return fs
	}
	rw := r.rewrites()
	r.buf = r.buf[:0]
	for i := range rw {
		r.buf = appendSeq(r.buf, &rw[i])
	}
	_, err := fs.bw.Write(r.buf)
	w.mu.Lock()
	fs.Records, fs.Bytes, fs.rewrites = uint64(len(rw)), fs.Bytes+uint64(len(r.buf)), uint64(len(rw))
	fs.TFirstNs, fs.TLastNs = rw[0].TNs, rw[len(rw)-1].TNs
	w.mu.Unlock()
	if err == nil {
		err = fs.bw.Flush() // the file is whole on the disk from the start, also for a reader of the orphan of a process that died
	}
	if err != nil {
		r.broken(KindSeqs, 0, 0, 0)
		return nil
	}
	w.seqsRewritten.Add(uint64(len(rw)))
	return fs
}

// ensureSeqFile makes sure that there is a sequence file to write to while sequences are open, so that the batch of files that
// is begun (after a rotation, after the size limit, after a recovery) has a sequence file with their open records even if no
// sequence is opened or closed in it. It does nothing while the log is unhealthy: the recovery is what it waits for.
func (r *runner) ensureSeqFile() {
	if r.cur[KindSeqs] == nil && len(r.openSeqs) > 0 && r.w.Healthy() && !r.closing {
		r.openSeqFile()
	}
}

// putSeqs writes sequence records. A sequence file starts with the rewrites of the sequences that are open; the table of those is
// brought up to date after every chunk that goes into a file, so that a file that is started in the middle of a batch begins with
// the sequences that the first part of the batch opened.
func (r *runner) putSeqs(recs []SeqRecord) {
	w := r.w
	const rsize = SeqRecordSize
	for off := 0; off < len(recs); {
		fs := r.cur[KindSeqs]
		if fs == nil {
			if fs = r.openSeqFile(); fs == nil {
				// the file cannot be made: the records are lost, but the writer knows the sequences all the same
				w.noteDropped(uint64(len(recs)-off), recs[off].TNs)
				r.track(recs[off:])
				return
			}
		}
		room := int((w.maxFile - int64(fs.Bytes)) / rsize)
		if room < 1 {
			room = 1
		}
		k := len(recs) - off
		if k > room {
			k = room
		}
		r.buf = r.buf[:0]
		for i := off; i < off+k; i++ {
			r.buf = appendSeq(r.buf, &recs[i])
		}
		if _, err := fs.bw.Write(r.buf); err != nil {
			r.track(recs[off:])
			r.broken(KindSeqs, uint64(k), uint64(len(recs)-off-k), recs[off].TNs)
			return
		}
		if fs.unflushT == 0 {
			fs.unflushT = recs[off].TNs
		}
		w.mu.Lock()
		if fs.Records == 0 {
			fs.TFirstNs = recs[off].TNs
		}
		fs.Records += uint64(k)
		fs.Bytes += uint64(k * rsize)
		fs.TLastNs = recs[off+k-1].TNs
		w.mu.Unlock()
		w.seqsWritten.Add(uint64(k))
		w.bytesWritten.Add(uint64(k * rsize))
		r.okRound = true
		r.track(recs[off : off+k])
		off += k
		if int64(fs.Bytes) >= w.maxFile {
			r.seal(KindSeqs)
		}
	}
}

// flushAll writes the buffers of every file; a file whose flush fails is cut back and sealed.
func (r *runner) flushAll() {
	w := r.w
	if w.tagw != nil { // the names first: a reader that sees a token sees its tag
		r.flushTags()
	}
	for _, t := range []*textLog{w.loads, w.xfers} {
		r.flushText(t)
	}
	for _, kind := range [...]int{KindSeqs, KindTokens, KindEntries, KindSteps} {
		if fs := r.cur[kind]; fs != nil {
			if err := fs.bw.Flush(); err != nil {
				r.broken(kind, 0, 0, 0)
			} else {
				fs.unflushT = 0
			}
		}
	}
}

// putTags puts tag lines into the buffer of tags.log.
func (r *runner) putTags(tags []Tag) {
	w := r.w
	for _, t := range tags {
		line := fmt.Sprintf("%d\t%s\n", t.ID, t.Name)
		w.tagPend = append(w.tagPend, t)
		if _, err := w.tagw.WriteString(line); err != nil { // the buffer made room by writing, and could not
			r.tagsFailed()
			continue
		}
		w.tagBuf += int64(len(line))
	}
}

// flushTags writes the tag lines in the buffer.
func (r *runner) flushTags() {
	w := r.w
	if err := w.tagw.Flush(); err != nil {
		r.tagsFailed()
		return
	}
	w.tagFlushed += w.tagBuf
	w.tagBuf, w.tagPend = 0, w.tagPend[:0]
}

// tagsFailed is what a failed write of tags.log leaves: the file is cut back to the end of the last line that was written whole (a
// short write must not leave a torn line that the next line would be glued to), the lines since then are counted as dropped, and
// they are kept to be written again after the recovery (retryTags).
func (r *runner) tagsFailed() {
	w := r.w
	w.noteError()
	r.badRound = true
	_ = w.tags.Truncate(w.tagFlushed)
	w.tagw.Reset(w.tags)
	w.noteDropped(uint64(len(w.tagPend)), 0)
	w.tagRetry = append(w.tagRetry, w.tagPend...)
	w.tagPend, w.tagBuf = nil, 0
}

// retryTags writes the tag lines that could not be written, now that the log is healthy again, before anything else of the round
// (a reader that sees a token sees its tag). They were counted as dropped when they failed; they are not counted again.
func (r *runner) retryTags() {
	w := r.w
	if len(w.tagRetry) == 0 || w.tagw == nil || w.tagBuf != 0 || !w.Healthy() {
		return
	}
	var n int64
	for _, t := range w.tagRetry {
		line := fmt.Sprintf("%d\t%s\n", t.ID, t.Name)
		if _, err := w.tagw.WriteString(line); err != nil {
			break
		}
		n += int64(len(line))
	}
	if err := w.tagw.Flush(); err != nil {
		w.noteError()
		r.badRound = true
		_ = w.tags.Truncate(w.tagFlushed)
		w.tagw.Reset(w.tags)
		return
	}
	w.tagFlushed += n
	w.tagRetry = nil
}

// flushText flushes a text log; on failure the file is cut back to what was flushed before and the lines are dropped.
func (r *runner) flushText(t *textLog) {
	if t == nil || t.f == nil {
		return
	}
	w := r.w
	if err := t.bw.Flush(); err != nil {
		w.noteError()
		r.badRound = true
		w.noteDropped(t.buffered, t.firstT)
		_ = t.f.Truncate(t.flushed)
		t.bw.Reset(t.f)
		w.mu.Lock()
		t.fs.Records -= min64u(t.fs.Records, t.buffered)
		t.fs.Bytes = uint64(t.flushed)
		w.mu.Unlock()
		t.bytes, t.buffered = t.flushed, 0
		return
	}
	t.flushed, t.buffered = t.bytes, 0
}

func min64u(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}

// putLine writes one event line to a text log, creating the file at the first event if it is a lazy one.
func (r *runner) putLine(t *textLog, line string, tNs uint64) {
	w := r.w
	if t.f == nil {
		if err := w.openText(t); err != nil {
			w.noteError()
			r.badRound = true
			w.noteDropped(1, tNs)
			return
		}
	}
	n, err := t.bw.WriteString(line + "\n")
	if err != nil {
		w.noteError()
		r.badRound = true
		w.noteDropped(1, tNs)
		return
	}
	t.bytes += int64(n)
	if t.buffered == 0 {
		t.firstT = tNs
	}
	t.buffered++
	w.mu.Lock()
	if t.fs.Records == 0 {
		t.fs.TFirstNs = tNs
	}
	t.fs.Records++
	t.fs.TLastNs = tNs
	t.fs.Bytes = uint64(t.bytes)
	w.mu.Unlock()
	w.bytesWritten.Add(uint64(n))
	r.okRound = true
	if t.bytes >= w.maxFile {
		r.flushText(t)
		r.sealText(t)
	}
}

// sealText ends the live file of a text log: it gets a numbered name and a new live file with the marker of this incarnation is
// started. A file without an event line is not sealed.
func (r *runner) sealText(t *textLog) *File {
	w := r.w
	if t.f == nil || t.fs.Records == 0 {
		return nil
	}
	r.flushText(t)
	if err := t.f.Sync(); err != nil {
		w.noteError()
		r.badRound = true
	}
	_ = t.f.Close()
	t.f, t.bw = nil, nil
	var final string
	for tries := 0; tries < 1000; tries++ {
		w.fileNo[t.kind]++
		final = filepath.Join(w.dir, fmt.Sprintf("%s-%06d.log", t.base, w.fileNo[t.kind]))
		err := renameNoReplace(t.path, final)
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EEXIST) {
			w.noteError()
			r.badRound = true
			final = ""
			break
		}
	}
	w.mu.Lock()
	var out *File
	if final != "" {
		t.fs.Name = filepath.Base(final)
		t.fs.Seq = w.fileNo[t.kind]
		t.fs.Sealed = true
		f := t.fs.File
		out = &f
	} else {
		// the live file could not be renamed: it stays the live file and is opened again below
		for i, f := range w.files {
			if f == t.fs {
				w.files = append(w.files[:i], w.files[i+1:]...)
				break
			}
		}
	}
	w.mu.Unlock()
	if err := w.openText(t); err != nil {
		// the next event tries again to create the file
		w.noteError()
		r.badRound = true
		t.f, t.bw, t.fs = nil, nil, nil
	}
	return out
}

// putTokens, putEntries and putStep write the three kinds of record of a Step; t is the time of the Step (for the account of the
// records that cannot be written).
func (r *runner) putTokens(evs []TokenEvent) {
	if len(evs) == 0 {
		return
	}
	r.buf = r.buf[:0]
	for i := range evs {
		r.buf = appendToken(r.buf, &evs[i])
	}
	first, last := &evs[0], &evs[len(evs)-1]
	r.putBin(KindTokens, r.buf, len(evs), first.StepID, last.StepID, first.TProducedNs, last.TProducedNs, first.TProducedNs, &r.w.tokensWritten)
}

func (r *runner) putEntries(recs []EntryRecord, t uint64) {
	if len(recs) == 0 {
		return
	}
	r.buf = r.buf[:0]
	for i := range recs {
		r.buf = appendEntry(r.buf, &recs[i])
	}
	r.putBin(KindEntries, r.buf, len(recs), recs[0].StepID, recs[len(recs)-1].StepID, 0, 0, t, &r.w.entriesWritten)
}

func (r *runner) putStep(rec *StepRecord) {
	r.buf = appendStep(r.buf[:0], rec)
	r.putBin(KindSteps, r.buf, 1, rec.StepID, rec.StepID, rec.TReleaseNs, rec.TReleaseNs, rec.TReleaseNs, &r.w.stepsWritten)
}

func (r *runner) process(item any) {
	w := r.w
	switch it := item.(type) {
	case stepItem:
		r.putTokens(it.events)
		r.putEntries(it.entries, it.rec.TReleaseNs)
		r.putStep(&it.rec)
		w.pending.Add(-1)
	case []TokenEvent:
		r.putTokens(it)
		w.pending.Add(-1)
	case []EntryRecord:
		r.putEntries(it, 0)
		w.pending.Add(-1)
	case []SeqRecord:
		r.putSeqs(it)
		w.pending.Add(-1)
	case seqsReset:
		r.openSeqs = nil
		w.pending.Add(-1)
	case StepRecord:
		r.putStep(&it)
		w.pending.Add(-1)
	case LoadLine:
		r.putLine(w.loads, string(it), lineTime(string(it)))
		w.pending.Add(-1)
	case XferLine:
		r.putLine(w.xfers, string(it), lineTime(string(it)))
		w.pending.Add(-1)
	case []Tag:
		if w.tagw != nil {
			r.putTags(it)
		}
		w.pending.Add(-1)
	}
}

// lineTime is the time at the start of a line of a text log (0 if there is none).
func lineTime(line string) uint64 {
	t, _, _ := strings.Cut(line, "\t")
	v, err := strconv.ParseInt(t, 10, 64)
	if err != nil || v < 0 {
		return 0
	}
	return uint64(v)
}

// beginRound writes what could not be written before and can be now.
func (r *runner) beginRound() {
	if r.w.Healthy() {
		r.retryTags()
	}
}

// endRound decides whether the log is healthy again: a round in which something was written and nothing failed, on a file system
// that has room. A healthy log has a sequence file while sequences are open.
func (r *runner) endRound() {
	w := r.w
	if r.okRound && !r.badRound && !w.Healthy() && w.roomToRecover() {
		w.markHealthy()
	}
	r.okRound, r.badRound = false, false
	if !w.Healthy() {
		if t := w.now(); t-w.lastProbe >= int64(probePeriod) {
			w.lastProbe = t
			w.probe()
		}
	}
	r.ensureSeqFile()
}

func (w *Writer) run() {
	defer close(w.done)
	r := &runner{w: w}
	take := func() ([]any, bool) {
		w.qmu.Lock()
		items, closed := w.pendingItems, w.closed
		w.pendingItems, w.pendingBytes = nil, 0
		w.qcond.Broadcast()
		w.qmu.Unlock()
		return items, closed
	}
	hasPending := func() bool {
		w.qmu.Lock()
		defer w.qmu.Unlock()
		return len(w.pendingItems) > 0
	}
	sealAll := func() (out []File) {
		for _, kind := range binKinds {
			if f := r.seal(kind); f != nil {
				out = append(out, *f)
			}
		}
		for _, t := range []*textLog{w.loads, w.xfers} {
			if f := r.sealText(t); f != nil {
				out = append(out, *f)
			}
		}
		return out
	}
	tick := time.NewTicker(writerPeriod)
	defer tick.Stop()
	idle, parked := 0, false
	for {
		var timer <-chan time.Time = tick.C
		if parked {
			timer = nil
		}
		select {
		case <-timer:
		case <-w.kick:
			if parked {
				parked = false
				w.parked.Store(false)
				idle = 0
				tick.Reset(writerPeriod)
			}
		case c := <-w.ctl:
			// everything handed over before the request is written first
			r.beginRound()
			items, _ := take()
			for _, item := range items {
				r.process(item)
			}
			r.flushAll()
			switch it := c.(type) {
			case rotateReq:
				if !w.Healthy() {
					w.lastProbe = w.now()
					w.probe()
				}
				// A log that has just recovered (through the probe of Release, which is not the writer's own) has no sequence file
				// yet: the set that is sealed here must have one, with the open records of the sequences that its entries name.
				r.ensureSeqFile()
				out := sealAll()
				// the next set of files has its sequence file now, with the open records of the sequences that are open
				r.ensureSeqFile()
				it.reply <- out
			case syncReq:
				r.ensureSeqFile() // a sequence file that the size limit ended is followed by the next one before Sync returns
				it.reply <- struct{}{}
			}
			r.endRound()
			continue
		}
		r.beginRound()
		items, closed := take()
		for _, item := range items {
			r.process(item)
		}
		if len(items) > 0 {
			idle = 0
			r.flushAll()
		} else {
			idle++
		}
		r.closing = closed
		r.endRound()
		if closed {
			items, _ = take()
			for _, item := range items {
				r.process(item)
			}
			break
		}
		if !parked && idle >= idleRounds && w.Healthy() && len(w.tagRetry) == 0 {
			// Park until a producer kicks. A producer that appended after the take above did not see the flag yet, so
			// look again once it is set. A log that is unhealthy does not park: it probes. Nor does a writer that has tag lines
			// to write again: the next round writes them, whether or not anything else happens.
			parked = true
			w.parked.Store(true)
			tick.Stop()
			if hasPending() {
				parked = false
				w.parked.Store(false)
				idle = 0
				tick.Reset(writerPeriod)
			}
		}
	}
	r.flushAll()
	for _, kind := range binKinds {
		r.seal(kind)
	}
	if w.tagw != nil {
		_ = w.tagw.Flush()
		_ = w.tags.Sync()
		_ = w.tags.Close()
	}
	for _, t := range []*textLog{w.loads, w.xfers} {
		if t != nil && t.f != nil {
			_ = t.bw.Flush()
			_ = t.f.Sync()
			_ = t.f.Close()
		}
	}
}

// listFiles describes the files of the directory that this writer knows: the ones it is writing, the sealed ones
// that have not been released, and the ones it took over at start. A sealed file that is no longer on disk (the
// grader removed it) is forgotten.
func (w *Writer) listFiles() []File {
	w.mu.Lock()
	var out []File
	kept := w.files[:0]
	for _, f := range w.files {
		if f.Sealed {
			if _, err := os.Stat(filepath.Join(w.dir, f.Name)); err != nil {
				continue
			}
		}
		kept = append(kept, f)
		out = append(out, f.File)
	}
	for i := len(kept); i < len(w.files); i++ {
		w.files[i] = nil
	}
	w.files = kept
	w.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Kind != out[j].Kind {
			return out[i].Kind < out[j].Kind
		}
		if out[i].Seq != out[j].Seq {
			return out[i].Seq < out[j].Seq
		}
		return out[i].Name < out[j].Name
	})
	return out
}

func appendToken(b []byte, e *TokenEvent) []byte {
	var r [TokenRecordSize]byte
	binary.LittleEndian.PutUint64(r[0:], e.StepID)
	binary.LittleEndian.PutUint64(r[8:], e.TProducedNs)
	binary.LittleEndian.PutUint64(r[16:], e.Seq)
	binary.LittleEndian.PutUint64(r[24:], e.Epoch)
	binary.LittleEndian.PutUint64(r[32:], e.EntryChargedNs)
	binary.LittleEndian.PutUint32(r[40:], e.PosLast)
	binary.LittleEndian.PutUint32(r[44:], e.Token)
	binary.LittleEndian.PutUint32(r[48:], e.TagID)
	binary.LittleEndian.PutUint64(r[56:], e.ModelRelease)
	binary.LittleEndian.PutUint64(r[64:], e.LoraRelease)
	return append(b, r[:]...)
}

func appendEntry(b []byte, e *EntryRecord) []byte {
	var r [EntryRecordSize]byte
	le := binary.LittleEndian
	le.PutUint64(r[0:], e.StepID)
	le.PutUint64(r[8:], e.Seq)
	le.PutUint32(r[16:], e.Pos)
	le.PutUint32(r[20:], e.NIn)
	le.PutUint32(r[24:], e.Flags)
	return append(b, r[:]...)
}

func appendSeq(b []byte, e *SeqRecord) []byte {
	var r [SeqRecordSize]byte
	le := binary.LittleEndian
	le.PutUint64(r[0:], e.TNs)
	le.PutUint64(r[8:], e.Seq)
	le.PutUint64(r[16:], e.Epoch)
	le.PutUint64(r[24:], e.Seed)
	le.PutUint64(r[32:], e.ModelRelease)
	le.PutUint64(r[40:], e.LoraRelease)
	le.PutUint32(r[48:], e.TagID)
	le.PutUint32(r[52:], e.TempBits)
	le.PutUint32(r[56:], e.TopPBits)
	le.PutUint16(r[60:], uint16(e.Kind))
	le.PutUint16(r[62:], uint16(e.Flags))
	return append(b, r[:]...)
}

func appendStep(b []byte, s *StepRecord) []byte {
	var r [StepRecordSize]byte
	le := binary.LittleEndian
	le.PutUint64(r[0:], s.StepID)
	le.PutUint64(r[8:], s.Epoch)
	le.PutUint64(r[16:], s.TAcceptNs)
	le.PutUint64(r[24:], s.TWakeNs)
	le.PutUint64(r[32:], s.TReleaseNs)
	le.PutUint64(r[40:], s.TStepModelNs)
	le.PutUint64(r[48:], s.ChargedNs)
	le.PutUint64(r[56:], uint64(s.LateNs))
	le.PutUint64(r[64:], uint64(s.WakeLateNs))
	le.PutUint64(r[72:], s.ComputeNs)
	le.PutUint64(r[80:], s.LockWaitNs)
	le.PutUint64(r[88:], s.RPCCPUNs)
	le.PutUint64(r[96:], s.SpinCPUNs)
	le.PutUint64(r[104:], s.DigestBlocksHit)
	le.PutUint64(r[112:], s.DigestBlocksComputed)
	le.PutUint64(r[120:], s.DigestSlotsHashed)
	le.PutUint32(r[128:], s.NEntries)
	le.PutUint32(r[132:], s.NSampled)
	le.PutUint32(r[136:], s.TablesBuilt)
	le.PutUint32(r[140:], s.Flags)
	le.PutUint64(r[144:], s.QueueWaitNs)
	return append(b, r[:]...)
}

// DecodeTokens parses the records of a token file's content (after the header); for tests and tools.
func DecodeTokens(b []byte) []TokenEvent {
	var out []TokenEvent
	le := binary.LittleEndian
	for len(b) >= TokenRecordSize {
		out = append(out, TokenEvent{
			StepID: le.Uint64(b[0:]), TProducedNs: le.Uint64(b[8:]), Seq: le.Uint64(b[16:]), Epoch: le.Uint64(b[24:]),
			EntryChargedNs: le.Uint64(b[32:]), PosLast: le.Uint32(b[40:]), Token: le.Uint32(b[44:]), TagID: le.Uint32(b[48:]),
			ModelRelease: le.Uint64(b[56:]), LoraRelease: le.Uint64(b[64:]),
		})
		b = b[TokenRecordSize:]
	}
	return out
}

// DecodeEntries parses the records of an entry file's content (after the header).
func DecodeEntries(b []byte) []EntryRecord {
	var out []EntryRecord
	le := binary.LittleEndian
	for len(b) >= EntryRecordSize {
		out = append(out, EntryRecord{StepID: le.Uint64(b[0:]), Seq: le.Uint64(b[8:]), Pos: le.Uint32(b[16:]), NIn: le.Uint32(b[20:]),
			Flags: le.Uint32(b[24:])})
		b = b[EntryRecordSize:]
	}
	return out
}

// DecodeSeqs parses the records of a sequence file's content (after the header).
func DecodeSeqs(b []byte) []SeqRecord {
	var out []SeqRecord
	le := binary.LittleEndian
	for len(b) >= SeqRecordSize {
		out = append(out, SeqRecord{TNs: le.Uint64(b[0:]), Seq: le.Uint64(b[8:]), Epoch: le.Uint64(b[16:]), Seed: le.Uint64(b[24:]),
			ModelRelease: le.Uint64(b[32:]), LoraRelease: le.Uint64(b[40:]), TagID: le.Uint32(b[48:]), TempBits: le.Uint32(b[52:]),
			TopPBits: le.Uint32(b[56:]), Kind: uint32(le.Uint16(b[60:])), Flags: uint32(le.Uint16(b[62:]))})
		b = b[SeqRecordSize:]
	}
	return out
}

// DecodeSteps parses the records of a step file's content (after the header).
func DecodeSteps(b []byte) []StepRecord {
	var out []StepRecord
	le := binary.LittleEndian
	for len(b) >= StepRecordSize {
		out = append(out, StepRecord{
			StepID: le.Uint64(b[0:]), Epoch: le.Uint64(b[8:]), TAcceptNs: le.Uint64(b[16:]), TWakeNs: le.Uint64(b[24:]),
			TReleaseNs: le.Uint64(b[32:]), TStepModelNs: le.Uint64(b[40:]), ChargedNs: le.Uint64(b[48:]),
			LateNs: int64(le.Uint64(b[56:])), WakeLateNs: int64(le.Uint64(b[64:])), ComputeNs: le.Uint64(b[72:]),
			LockWaitNs: le.Uint64(b[80:]), RPCCPUNs: le.Uint64(b[88:]), SpinCPUNs: le.Uint64(b[96:]),
			DigestBlocksHit: le.Uint64(b[104:]), DigestBlocksComputed: le.Uint64(b[112:]), DigestSlotsHashed: le.Uint64(b[120:]),
			NEntries: le.Uint32(b[128:]), NSampled: le.Uint32(b[132:]), TablesBuilt: le.Uint32(b[136:]), Flags: le.Uint32(b[140:]),
			QueueWaitNs: le.Uint64(b[144:]),
		})
		b = b[StepRecordSize:]
	}
	return out
}
