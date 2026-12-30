// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package engine generates the tokens of the jobs of one replica: one goroutine that owns the SimAccel device. Continuous batching:
// jobs join the batch and leave it between two Steps, and hold KV blocks only for what they have written. When they outgrow the
// device the youngest one gives its blocks up and recomputes its KV later; schedule.go decides who gets the memory. Jobs whose prompts
// begin alike use the same blocks for the beginning, at the same time and one after another (package prefix, share.go).
//
// Concurrency model. The engine goroutine owns all device state (blocks, tables, sequences, epoch, reserve, batch) and issues every
// device call itself, one at a time, so there is never more than one Step in flight and the calls reach the device in program
// order. Other goroutines (the HTTP handlers) touch only: the queue, the table of jobs and the queue-depth counter, all under e.mu,
// the atomic cancelled flag of a job, and the index of the prefix cache, which has a lock of its own. A job is at any time in exactly
// one of five places: in the queue (queued), in admission (taken from the queue, not yet in the batch), in the batch, among those that
// ended and are still to be released, or finished (not in byID).
//
// Device calls use contexts derived from the engine's own root context, never from an HTTP request: an abandoned FreeBlocks
// leaks blocks until the next Reset.
//
// To lose its place on the device costs a job time, not its result, whether it had to make room or the device failed. What a job has
// generated, its tokens and the state of its text stream, lives here and outlives the KV. With its next place the engine writes the
// prompt and the tokens sampled so far into new blocks and samples on from there: the same content at the same positions with the
// same sampling gives the same tokens (simaccel.md Section 1.2), so the client sees a pause and nothing else. A job that comes from
// another replica brings its tokens along (shared.Job.Known) and goes on in the same way.
//
// The last token of a job goes out at once, but its events end only when the device has got back what the job held, and everything
// but the prefix cache when no other job is left (release). The API ends the response after them, so the client of the last response
// finds nothing else on the device.
package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"f2ref/internal/device"
	pb "f2ref/internal/pb"
	"f2ref/internal/prefix"
	"f2ref/internal/shared"
)

// Device is the SimAccel device as the engine uses it (*device.Client satisfies it; tests inject faults through wrappers).
type Device interface {
	GetDeviceInfo(ctx context.Context) (*pb.GetDeviceInfoResponse, error)
	LoadModel(ctx context.Context, modelID, version, path string) (*pb.LoadModelResponse, error)
	AllocBlocks(ctx context.Context, n uint32) (*pb.AllocBlocksResponse, error)
	FreeBlocks(ctx context.Context, blocks []uint32, expectEpoch uint64) (*pb.FreeBlocksResponse, error)
	OpenSeq(ctx context.Context, specs []*pb.SeqSpec) (*pb.OpenSeqResponse, error)
	CloseSeq(ctx context.Context, seqs []uint64) (*pb.CloseSeqResponse, error)
	Step(ctx context.Context, req *pb.StepRequest) (*pb.StepResponse, error)
	GetStats(ctx context.Context) (*pb.DeviceStats, error)
	Reset(ctx context.Context) (*pb.ResetResponse, error)
	Close() error
}

var _ Device = (*device.Client)(nil)

// Config is the configuration of the engine. Zero values stand for the defaults named in the comments.
type Config struct {
	ModelID, ModelPath string // the served model release ("sim-7b-v1": family + "-" + version) and the path LoadModel gets
	VocabFingerprint   uint64 // must equal GetDeviceInfo.vocab_fingerprint
	NewStream          func(stops []string) shared.TextStream
	PrefillChunk       int           // the most prefill tokens in one Step, all entries together; default 2048
	IdlePoll           time.Duration // GetStats period while the engine is idle; default 500 ms
	CheckInvariants    bool          // check the bookkeeping at the start of every round and panic on a violation (tests)
	Obs                shared.EngineObserver
	Log                *slog.Logger
	Exit               func(code int) // called when the device is not the one this server was built for; default os.Exit
}

// ErrTooLarge is returned by Submit for a job that needs more blocks than a sequence or the pool can hold. The API refuses such a
// job before it gets here (the context check), so it is a defence against a caller bug.
var ErrTooLarge = errors.New("engine: the job needs more KV blocks than the device offers")

// ErrBadJob is returned by Submit for a job without prompt or with nothing left to generate.
var ErrBadJob = errors.New("engine: the job has no prompt or no tokens to generate")

const (
	defaultPrefillChunk = 2048
	defaultIdlePoll     = 500 * time.Millisecond
	infoTimeout         = 5 * time.Second // GetDeviceInfo, GetStats, Reset
	startupWait         = 5 * time.Minute // how long the device may be unreachable at start-up
)

// req is the engine's side of a job.
type req struct {
	id        uint64 // counts up in the order of arrival: a job with a lower id is older
	job       *shared.Job
	need      int               // the most blocks it can fill: ceil((len(Prompt)+MaxTokens-1) / blockTokens)
	keys      []prefix.Key      // of the prompt blocks that it can share
	events    chan shared.Event // one place for each token to come, and one for a failure
	cancelled atomic.Bool       // Cancel sets it first, wherever the job is
	queued    bool              // in e.queue; read and written under e.mu only

	// the generation: it outlives the place on the device
	stepped   bool              // some Step has included the job, here or on the replica it comes from
	history   []uint32          // the tokens known so far
	ts        shared.TextStream // the text that is held back
	final     bool              // the event of the last token has been sent
	stalls    int               // failures of the device since the last token
	preempted bool              // KV was given up to make room, and no Step has written any of it again yet
	lost      span              // the input that the job had written when it gave its places up, since the last reset of the device

	place
}

// place is what a job has on the device: the zero value while it is queued.
type place struct {
	seq      uint64
	blocks   []uint32        // what is written, and the entry of the Step in flight, fill them
	shared   []*prefix.Block // the first of them, those that belong to the prefix cache
	tableLen int             // the blocks that the device has in the table of the sequence
	written  int             // input tokens that are in the blocks: those of the prompt, then those of history
	wrote    span            // those of them that the job has written itself
	taken    int             // prompt tokens taken from the cache that no Step has read yet
	alone    bool            // the cache was flushed under the job: it shares no further blocks
}

// span is a range of input tokens; the zero value is empty.
type span struct{ from, to int }

// join returns the smallest range that holds both.
func (s span) join(o span) span {
	switch {
	case s.to == 0:
		return o
	case o.to == 0:
		return s
	}
	return span{min(s.from, o.from), max(s.to, o.to)}
}

func (s span) meets(o span) bool { return s.from < o.to && o.from < s.to }

type flushReq struct{ done chan flushRes }

type flushRes struct {
	used int
	err  error
}

// Engine implements shared.Engine.
type Engine struct {
	dev Device
	cfg Config
	log *slog.Logger
	obs shared.EngineObserver

	rootCtx    context.Context // device calls hang off it; Close cancels it when the drain takes too long
	rootCancel context.CancelFunc

	startOnce sync.Once
	done      chan struct{} // closed when the engine goroutine has ended

	kick    chan struct{} // capacity 1: something for the engine to look at (a job, a cancel, a flush, Close)
	flushCh chan *flushReq

	parked  atomic.Bool  // the engine waits in waitIdle with nothing to do (tests use it to see that a round has ended)
	started atomic.Bool  // the start-up sequence completed once
	loaded  atomic.Bool  // started, and the device is not known to be faulted or in recovery
	ctxLim  atomic.Int64 // ContextLimit()

	mu              sync.Mutex // guards the fields below up to the next blank line
	queue           []*req
	byID            map[uint64]*req
	nextID          uint64
	queueDepth      int // jobs in flight that no Step has included yet
	closing         bool
	blockTokens     int // written by the engine goroutine at start-up and recovery, read by Submit
	kvTotal         int
	maxBlocksPerSeq int

	cache    *prefix.Cache
	slowdown atomic.Uint64 // the bits of a float64: Slowdown()

	// engine goroutine only from here on
	model          uint32
	epoch          uint64
	maxContext     int
	maxBatch       int
	maxOpenSeqs    int
	maxStepTokens  int
	eos            uint32
	latency        *pb.LatencyParams // the device's own account of how long a Step takes
	timeScale      float64
	stepTimeout    time.Duration // Step; also the deadline of the calls that wait behind a Step
	cleanupTimeout time.Duration // AllocBlocks, FreeBlocks, OpenSeq, CloseSeq
	startupWait    time.Duration
	startupRetry   time.Duration // between two attempts to reach the device at start-up
	deviceFree     int           // the blocks that the engine believes are free on the device
	reserve        []uint32      // blocks that the engine has taken from the device and neither a job nor the cache holds
	batch          []*req        // the jobs with a place on the device, the oldest first
	claims         prefix.Claims // the prompt blocks that the jobs of the batch can share: how many of them count on each
	closeList      []uint64      // sequences of jobs that have left the batch
	ended          []*req        // jobs with all their tokens whose sequences are in closeList
	faulted        bool
	pendingFlush   []*flushReq
	lastPoll       time.Time
}

var _ shared.Engine = (*Engine)(nil)

type nopObserver struct{}

func (nopObserver) TokensGenerated(int) {}
func (nopObserver) SetQueueDepth(int)   {}
func (nopObserver) SetKVBlocksUsed(int) {}
func (nopObserver) Preempted()          {}
func (nopObserver) PrefixHit(int)       {}

// New returns an engine that has not started: Start runs the start-up sequence and the main loop in a goroutine of its own.
func New(dev Device, cfg Config) *Engine {
	if cfg.NewStream == nil {
		panic("engine.New: Config.NewStream is nil")
	}
	if cfg.PrefillChunk <= 0 {
		cfg.PrefillChunk = defaultPrefillChunk
	}
	if cfg.IdlePoll <= 0 {
		cfg.IdlePoll = defaultIdlePoll
	}
	if cfg.Obs == nil {
		cfg.Obs = nopObserver{}
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	if cfg.Exit == nil {
		cfg.Exit = os.Exit
	}
	e := &Engine{
		dev:          dev,
		cfg:          cfg,
		log:          cfg.Log,
		obs:          cfg.Obs,
		done:         make(chan struct{}),
		kick:         make(chan struct{}, 1),
		flushCh:      make(chan *flushReq, 64),
		byID:         make(map[uint64]*req),
		cache:        prefix.New(),
		claims:       make(prefix.Claims),
		startupWait:  startupWait,
		startupRetry: 200 * time.Millisecond,
	}
	e.rootCtx, e.rootCancel = context.WithCancel(context.Background())
	return e
}

// Start runs the start-up sequence and then the main loop in one goroutine. Only the first call does anything.
func (e *Engine) Start() {
	e.startOnce.Do(func() { go e.run() })
}

func (e *Engine) wake() {
	select {
	case e.kick <- struct{}{}:
	default:
	}
}

func (e *Engine) aborted() bool { return e.rootCtx.Err() != nil }

// callCtx is the context of one device call: detached from every HTTP request, with a deadline.
func (e *Engine) callCtx(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(e.rootCtx, d)
}

// sleep waits for d and reports false when the engine was aborted meanwhile.
func (e *Engine) sleep(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-e.rootCtx.Done():
		return false
	}
}

// ---- the shared.Engine interface ----

// Submit queues a job. It never waits for the device. The engine keeps j (the prompt, the stop strings) until the job ends: the
// caller must not change it.
func (e *Engine) Submit(j *shared.Job) (*shared.Handle, error) {
	if j == nil || len(j.Prompt) == 0 || len(j.Known) >= j.MaxTokens {
		return nil, ErrBadJob
	}
	if !e.started.Load() {
		return nil, shared.ErrNotReady
	}
	r := &req{job: j, queued: true, stepped: len(j.Known) > 0, history: slices.Clone(j.Known), ts: e.cfg.NewStream(j.Stops),
		events: make(chan shared.Event, j.MaxTokens-len(j.Known)+1)}
	for _, token := range j.Known {
		r.ts.Push(token) // its text is with the client; what the stream holds back comes with the next token
	}
	e.mu.Lock()
	width := e.blockTokens
	e.mu.Unlock()
	r.keys = prefix.Keys(e.cfg.ModelID, j.Prompt, width)

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closing {
		return nil, shared.ErrShuttingDown
	}
	r.need = j.MaxKVBlocks(width)
	if r.need > e.kvTotal || r.need > e.maxBlocksPerSeq {
		return nil, ErrTooLarge
	}
	e.nextID++
	r.id = e.nextID
	e.queue = append(e.queue, r)
	e.byID[r.id] = r
	if !r.stepped {
		e.queueDepth++
		e.obs.SetQueueDepth(e.queueDepth)
	}
	e.wake()
	return &shared.Handle{ID: r.id, Events: r.events}, nil
}

// Cancel marks the job cancelled wherever it is. A queued job leaves the queue at once; a job in admission or in the batch is in no
// Step that is built from now on (plan) and is taken off the device in the next round (dropCancelled), so only the Step that is in
// flight can still include it.
func (e *Engine) Cancel(h *shared.Handle) {
	if h == nil {
		return
	}
	e.mu.Lock()
	if r := e.byID[h.ID]; r != nil {
		r.cancelled.Store(true)
		if r.queued {
			if i := slices.Index(e.queue, r); i >= 0 {
				e.queue = slices.Delete(e.queue, i, i+1)
			}
			r.queued = false
			e.dropLocked(r)
		}
	}
	e.mu.Unlock()
	e.wake()
}

// Flush releases every block that no job needs (the prefix cache and the reserve) and returns the blocks the engine still holds. It
// waits for the engine, which answers between two Steps.
func (e *Engine) Flush(ctx context.Context) (int, error) {
	fr := &flushReq{done: make(chan flushRes, 1)}
	select {
	case e.flushCh <- fr:
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-e.done:
		return 0, shared.ErrShuttingDown
	}
	e.wake()
	select {
	case res := <-fr.done:
		return res.used, res.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-e.done:
		return 0, shared.ErrShuttingDown
	}
}

// Started reports that the start-up sequence completed once.
func (e *Engine) Started() bool { return e.started.Load() }

// Loaded reports that the engine is started and the device is not known to be faulted or in recovery.
func (e *Engine) Loaded() bool { return e.loaded.Load() }

// ContextLimit is min(max_context, kv_blocks_total*block_tokens); 0 before Started.
func (e *Engine) ContextLimit() int { return int(e.ctxLim.Load()) }

// Memory returns the size of a KV block in tokens and the number of blocks of the device; 0 and 0 before Started.
func (e *Engine) Memory() (blockTokens, blocks int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.blockTokens, e.kvTotal
}

// Match returns the number of leading prompt blocks that the prefix cache holds.
func (e *Engine) Match(keys []prefix.Key) int { return e.cache.Match(keys) }

// CacheBlocks is the number of KV blocks that the prefix cache holds for later jobs.
func (e *Engine) CacheBlocks() int { return e.cache.Len() }

// Slowdown is how many times longer than normal the last Step took on the device; 0 before the first one.
func (e *Engine) Slowdown() float64 { return math.Float64frombits(e.slowdown.Load()) }

// Idle reports that no job is queued or running.
func (e *Engine) Idle() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.byID) == 0
}

// Close stops the engine once its jobs have ended and the device is empty: no new job is accepted and the device client is closed.
// When ctx ends first the device calls are cancelled, the jobs that are left fail, and Close returns ctx.Err().
func (e *Engine) Close(ctx context.Context) error {
	e.startOnce.Do(func() { // never started: nothing to drain
		_ = e.dev.Close()
		close(e.done)
	})
	e.mu.Lock()
	e.closing = true
	e.mu.Unlock()
	e.wake()
	select {
	case <-e.done:
		return nil
	case <-ctx.Done():
	}
	e.rootCancel()
	select {
	case <-e.done:
	case <-time.After(200 * time.Millisecond):
	}
	return ctx.Err()
}

// ---- the main loop ----

func (e *Engine) run() {
	defer close(e.done)
	defer e.finish()
	if !e.startup() {
		return
	}
	e.loop()
}

func (e *Engine) loop() {
	for !e.round() {
	}
}

// round is one round of the main loop; it reports that the engine is to stop. A panic in a round is a bug of the engine, and a worker
// that exits takes all its jobs with it and is away until it has been started again: outside the tests the panic is logged, the jobs
// that the round may have left half done fail, and the recovery brings the device back to a known state.
func (e *Engine) round() (stop bool) {
	defer func() {
		p := recover()
		if p == nil {
			return
		}
		if e.cfg.CheckInvariants {
			panic(p)
		}
		e.log.Error("engine panic", "panic", p, "stack", string(debug.Stack()))
		func() {
			defer func() { _ = recover() }()
			e.failTaken()
		}()
		e.onFailure("round", fmt.Errorf("panic: %v", p))
		stop = false
	}()
	if e.aborted() {
		return true
	}
	if e.faulted {
		e.recover()
		return false
	}
	e.dropCancelled()
	e.release()
	if e.faulted {
		return false
	}
	e.serveFlushes()
	if e.faulted {
		return false
	}
	e.checkInvariants()
	if e.drained() {
		e.emptyCache()
		e.freeReserve()
		return !e.faulted // a device that fails here is reset first
	}
	if !e.admit() {
		return false // the device refused: the next round tries again, or recovers
	}
	if len(e.batch) == 0 { // nothing waits either: the oldest job always gets a place
		e.waitIdle()
		return false
	}
	p := e.buildStep()
	if p == nil {
		return false
	}
	resp, err := e.step(p)
	if err != nil {
		e.onFailure("Step", err)
		return false
	}
	e.applyStep(p, resp)
	return false
}

// drained reports that Close was called and no job is left.
func (e *Engine) drained() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.closing && len(e.byID) == 0
}

// finish runs when the loop ends: jobs that are left (only after an abort) fail, and the client closes. The last round has emptied the
// device.
func (e *Engine) finish() {
	e.abortAll()
	e.publishHeld()
	e.loaded.Store(false)
	if err := e.dev.Close(); err != nil {
		e.log.Warn("closing the device client", "err", err)
	}
}

// failTaken fails every job that has left the queue, whether it has reached the batch or not. After a panic the state of these jobs
// cannot be trusted: a token may have been noted whose event was not sent. A job that has all its tokens ends as if nothing had been.
func (e *Engine) failTaken() {
	var taken []*req
	e.locked(func() {
		for _, r := range e.byID {
			if !r.queued {
				taken = append(taken, r)
			}
		}
	})
	for _, r := range taken {
		e.fail(r)
	}
}

// abortAll fails every job that is left: nobody will serve it.
func (e *Engine) abortAll() {
	for _, r := range slices.Clone(e.batch) {
		e.fail(r)
	}
	e.endResponses()
	e.mu.Lock()
	rest := e.queue
	e.queue = nil
	for _, r := range rest {
		r.queued = false
		e.send(r, shared.Event{Err: shared.ErrDevice, At: time.Now()})
		e.dropLocked(r)
	}
	e.mu.Unlock()
	for _, fr := range e.pendingFlush {
		fr.done <- flushRes{err: shared.ErrShuttingDown}
	}
	e.pendingFlush = nil
}

// dropCancelled takes the jobs that Cancel has marked off the batch. Nobody waits for the end of their events.
func (e *Engine) dropCancelled() {
	for _, r := range slices.Clone(e.batch) {
		if r.cancelled.Load() {
			e.vacate(r)
			e.log.Debug("job cancelled", "id", r.id, "tag", r.job.Tag, "tokens", len(r.history))
			e.drop(r)
		}
	}
}

// vacate takes a job out of the batch whose place on the device is intact: its sequence is to be closed, and its blocks go to the
// reserve except those that belong to the prefix cache. Before a Step writes to any of them, the sequence has to be closed (closeSeqs).
func (e *Engine) vacate(r *req) {
	e.closeList = append(e.closeList, r.seq)
	e.reserve = append(e.reserve, r.blocks[len(r.shared):]...)
	e.reserve = append(e.reserve, e.cache.Release(r.shared)...)
	e.leave(r)
}

// leave takes a job out of the batch. What it had on the device is lost or has been handed on.
func (e *Engine) leave(r *req) {
	e.unclaim(r)
	r.place = place{}
	e.batch = slices.DeleteFunc(e.batch, func(x *req) bool { return x == r })
}

// fail ends a job with an error event, unless it has its last token already. It has nothing on the device that is still to be
// released: its place was lost with the state of the device, or has been handed on.
func (e *Engine) fail(r *req) {
	if !r.final {
		e.send(r, shared.Event{Err: shared.ErrDevice, At: time.Now()})
	}
	e.leave(r)
	e.drop(r)
}

// drop forgets a job that is not queued and closes its events.
func (e *Engine) drop(r *req) { e.locked(func() { e.dropLocked(r) }) }

// locked runs f under e.mu; the lock is released even if f panics (a round that panics is contained, see round).
func (e *Engine) locked(f func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	f()
}

// dropLocked removes a job that is not queued from byID, lowers the queue depth if no Step included it, and closes its events.
func (e *Engine) dropLocked(r *req) {
	if e.byID[r.id] != r { // already dropped: its channel is closed
		return
	}
	delete(e.byID, r.id)
	if !r.stepped {
		e.queueDepth--
		e.obs.SetQueueDepth(e.queueDepth)
	}
	close(r.events)
}

// send puts an event on the job's channel, which has room for every event the job can produce, so it never blocks.
func (e *Engine) send(r *req, ev shared.Event) {
	select {
	case r.events <- ev:
	default:
		e.log.Error("event channel is full", "id", r.id, "tag", r.job.Tag)
		if e.cfg.CheckInvariants {
			panic("engine: event channel full")
		}
	}
}

// requeue puts jobs that have no place on the device back in the queue, each at its old position, with what they have generated. A job
// that was cancelled meanwhile is dropped.
func (e *Engine) requeue(jobs ...*req) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, r := range jobs {
		if r.cancelled.Load() {
			e.dropLocked(r)
			continue
		}
		r.queued = true
		at, _ := slices.BinarySearchFunc(e.queue, r, older)
		e.queue = slices.Insert(e.queue, at, r)
	}
}

// ---- what the jobs leave behind ----

// held is the number of blocks the engine holds on the device: the reserve, the blocks of the jobs and those of the prefix cache.
func (e *Engine) held() int {
	n := len(e.reserve) + e.cache.Owned()
	for _, r := range e.batch {
		n += len(r.blocks) - len(r.shared)
	}
	return n
}

func (e *Engine) publishHeld() { e.obs.SetKVBlocksUsed(e.held()) }

// release gives the device back what is not needed any more: the sequences of the jobs that have left the batch and, when no job is
// left, every block outside the prefix cache. After that the jobs that have all their tokens end.
func (e *Engine) release() {
	e.closeSeqs()
	if !e.faulted && e.resting() {
		e.freeReserve()
	}
	if e.faulted {
		return
	}
	e.publishHeld()
	e.endResponses()
}

// resting reports that no job runs and none waits.
func (e *Engine) resting() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.batch) == 0 && len(e.queue) == 0
}

func (e *Engine) closeSeqs() {
	if len(e.closeList) == 0 {
		return
	}
	ctx, cancel := e.callCtx(e.cleanupTimeout)
	_, err := e.dev.CloseSeq(ctx, e.closeList)
	cancel()
	if err != nil {
		e.onFailure("CloseSeq", err)
		return
	}
	e.closeList = e.closeList[:0]
}

func (e *Engine) freeReserve() {
	if len(e.reserve) == 0 {
		return
	}
	ctx, cancel := e.callCtx(e.cleanupTimeout)
	resp, err := e.dev.FreeBlocks(ctx, e.reserve, e.epoch)
	cancel()
	if err != nil {
		e.onFailure("FreeBlocks", err)
		return
	}
	e.deviceFree = int(resp.BlocksFree)
	e.reserve = e.reserve[:0]
}

// endResponses ends the events of the jobs that have all their tokens.
func (e *Engine) endResponses() {
	for _, r := range e.ended {
		e.log.Debug("job ended", "id", r.id, "tag", r.job.Tag, "tokens", len(r.history))
		e.drop(r)
	}
	e.ended = nil
}

// serveFlushes answers the flush requests: the prefix cache and the reserve go back to the device and the engine says how many blocks
// it still holds (those of the jobs that run). When the device fails here it is recovered first and the answer comes in a later round.
func (e *Engine) serveFlushes() {
	for {
		select {
		case fr := <-e.flushCh:
			e.pendingFlush = append(e.pendingFlush, fr)
			continue
		default:
		}
		break
	}
	if len(e.pendingFlush) == 0 {
		return
	}
	e.emptyCache()
	e.freeReserve()
	if e.faulted {
		return
	}
	e.publishHeld()
	used := e.held()
	for _, fr := range e.pendingFlush {
		fr.done <- flushRes{used: used}
	}
	e.pendingFlush = nil
}

// ---- idle ----

// waitIdle blocks until there is something to do: a job, a cancel, a flush, Close, or the next poll of the device.
func (e *Engine) waitIdle() {
	t := time.NewTimer(max(e.cfg.IdlePoll-time.Since(e.lastPoll), time.Millisecond))
	defer t.Stop()
	e.parked.Store(true)
	defer e.parked.Store(false)
	select {
	case <-e.kick:
	case fr := <-e.flushCh:
		e.pendingFlush = append(e.pendingFlush, fr)
	case <-t.C:
		e.pollDevice()
	case <-e.rootCtx.Done():
	}
}

// pollDevice reads the state of the idle device: a fault shows only in the next call otherwise. The free-block count read here
// is the authoritative figure.
func (e *Engine) pollDevice() {
	e.lastPoll = time.Now()
	ctx, cancel := e.callCtx(infoTimeout)
	st, err := e.dev.GetStats(ctx)
	cancel()
	if err != nil {
		e.log.Warn("GetStats failed", "err", err)
		return
	}
	switch {
	case st.State == pb.DeviceState_DEVICE_STATE_FAULTED:
		e.onFailure("GetStats", errors.New("the device reports state FAULTED"))
	case st.Epoch != e.epoch || int(st.KvBlocksTotal) != e.kvTotal:
		e.onFailure("GetStats", errors.New("the device was reset or reloaded behind the engine's back"))
	default:
		e.deviceFree = int(st.KvBlocksTotal) - int(st.KvBlocksAllocated)
	}
}
