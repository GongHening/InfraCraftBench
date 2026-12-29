// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package engine is the generation engine of the F2-D2 reference: one goroutine that owns the SimAccel device. Static batches,
// whole-request reservation of KV blocks, FIFO without overtaking.
//
// Concurrency model. The engine goroutine owns all device state (blocks, tables, sequences, epoch, reserve, batch) and issues every
// device call itself, one at a time, so there is never more than one Step in flight and the calls reach the device in program
// order. Other goroutines (the HTTP handlers) touch only: the FIFO queue, the table of jobs and the queue-depth counter, all
// under e.mu, and the atomic cancelled flag of a job. A job is at any time in exactly one of four places: in the queue (queued),
// in formation (taken from the queue, not yet in the batch), in the batch, or finished (not in byID).
//
// Device calls use contexts derived from the engine's own root context, never from an HTTP request: an abandoned FreeBlocks
// leaks blocks until the next Reset.
package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	Prefix             bool
	Continuous         bool   // Admit waiting requests between Steps and allocate KV as sequences grow.
	ModelID, ModelPath string // the served model release ("sim-7b-v1": family + "-" + version) and the path LoadModel gets
	VocabFingerprint   uint64 // must equal GetDeviceInfo.vocab_fingerprint
	NewStream          func(stops []string) shared.TextStream
	PrefillChunk       int           // prompt tokens per Step across all prefill entries; default 2048
	ReserveCap         int           // blocks kept allocated after a request ends; default kv_blocks_total/4
	FormWindow         time.Duration // wait before a batch is formed after the engine woke from idle; default 5 ms
	IdlePoll           time.Duration // GetStats period while the engine is idle; default 500 ms
	CheckInvariants    bool          // check the bookkeeping at the start of every round and panic on a violation (tests)
	Obs                shared.EngineObserver
	Log                *slog.Logger
	Exit               func(code int) // called when the device is not the one this server was built for; default os.Exit
}

// ErrTooLarge is returned by Submit for a job that needs more blocks than a sequence or the pool can hold. The API refuses such a
// job before it gets here (the context check), so it is a defence against a caller bug.
var ErrTooLarge = errors.New("engine: the job needs more KV blocks than the device offers")

// ErrBadJob is returned by Submit for a job without prompt or with max_tokens < 1.
var ErrBadJob = errors.New("engine: the job has no prompt or no tokens to generate")

const (
	defaultPrefillChunk = 2048
	defaultFormWindow   = 5 * time.Millisecond
	defaultIdlePoll     = 500 * time.Millisecond
	infoTimeout         = 5 * time.Second // GetDeviceInfo, GetStats, Reset
	startupWait         = 5 * time.Minute // how long the device may be unreachable at start-up
)

type retireReason int

const (
	retireFinished retireReason = iota
	retireCancelled
)

// req is the engine's side of a job.
type req struct {
	prefixKeys          []prefix.Key
	published, cacheHit int
	id                  uint64
	job                 *shared.Job
	need                int               // reserved blocks: ceil((len(Prompt)+MaxTokens-1) / blockTokens)
	events              chan shared.Event // capacity MaxTokens+1
	cancelled           atomic.Bool       // Cancel sets it first, wherever the job is
	queued              bool              // in e.queue; read and written under e.mu only

	// the device state of the current attempt; all of it is cleared when the job goes back to the queue
	seq           uint64
	blocks        []uint32 // the whole reservation; the first prefill entry attaches it to the table in one go
	tableLen      int
	prefilled     int  // prompt tokens already written on the device
	stepped       bool // some Step that was sent included this attempt
	n             int  // tokens sampled so far
	last          uint32
	ts            shared.TextStream
	final         bool
	history       []uint32 // Sampled token IDs, independent of streamed text.
	resumePending bool     // The next successful Step recomputes previously written KV.
	waitFor       uint64   // Resume when this older active job has freed its KV.
}

func (r *req) resetAttempt() {
	r.seq, r.blocks, r.tableLen, r.prefilled = 0, nil, 0, 0
	r.stepped, r.n, r.last, r.ts, r.final = false, 0, 0, nil, false
	r.history, r.resumePending, r.waitFor = nil, false, 0
}

type flushReq struct{ done chan flushRes }

type flushRes struct {
	used int
	err  error
}

// Engine implements shared.Engine.
type Engine struct {
	cache     prefix.Cache
	latency   *pb.LatencyParams
	timeScale float64
	slowdown  atomic.Uint64
	dev       Device
	cfg       Config
	log       *slog.Logger
	obs       shared.EngineObserver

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

	// engine goroutine only from here on
	model          uint32
	epoch          uint64
	maxContext     int
	maxBatch       int
	maxOpenSeqs    int
	maxStepTokens  int
	eos            uint32
	reserveCap     int
	stepTimeout    time.Duration // Step; also the deadline of the calls that wait behind a Step
	cleanupTimeout time.Duration // AllocBlocks, FreeBlocks, OpenSeq, CloseSeq
	startupWait    time.Duration
	startupRetry   time.Duration // between two attempts to reach the device at start-up
	deviceFree     int           // the blocks that the engine believes are free on the device
	reserve        []uint32
	batch          []*req
	closeList      []uint64 // sequences of the jobs that ended this round
	freeList       []uint32 // their blocks
	faulted        bool
	pendingFlush   []*flushReq
	lastPoll       time.Time
}

var _ shared.Engine = (*Engine)(nil)

type nopObserver struct{}

func (nopObserver) TokensGenerated(int) {}
func (nopObserver) SetQueueDepth(int)   {}
func (nopObserver) SetKVBlocksUsed(int) {}

// New returns an engine that has not started: Start runs the start-up sequence and the main loop in a goroutine of its own.
func New(dev Device, cfg Config) *Engine {
	if cfg.NewStream == nil {
		panic("engine.New: Config.NewStream is nil")
	}
	if cfg.PrefillChunk <= 0 {
		cfg.PrefillChunk = defaultPrefillChunk
	}
	if cfg.FormWindow <= 0 {
		cfg.FormWindow = defaultFormWindow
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
	if j == nil || len(j.Prompt) == 0 || j.MaxTokens < 1 {
		return nil, ErrBadJob
	}
	if !e.started.Load() {
		return nil, shared.ErrNotReady
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closing {
		return nil, shared.ErrShuttingDown
	}
	need := (len(j.Prompt) + j.MaxTokens - 1 + e.blockTokens - 1) / e.blockTokens
	if need > e.kvTotal || need > e.maxBlocksPerSeq {
		return nil, ErrTooLarge
	}
	e.nextID++
	r := &req{id: e.nextID, job: j, need: need, events: make(chan shared.Event, j.MaxTokens+1), queued: true}
	e.queue = append(e.queue, r)
	e.byID[r.id] = r
	e.queueDepth++
	e.obs.SetQueueDepth(e.queueDepth)
	e.wake()
	return &shared.Handle{ID: r.id, Events: r.events}, nil
}

// Cancel marks the job cancelled wherever it is. A queued job leaves the queue at once; a job in formation or in the batch is taken
// off by the engine before the next Step is built (dropCancelled), so only the Step that is in flight can still include it.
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

// Flush releases every block that no job needs (the reserve) and returns the blocks the engine still holds. It waits for the
// engine, which answers between two Steps.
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

// Idle reports that no job is queued or running.
func (e *Engine) Idle() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.byID) == 0
}

// Close stops the engine once its jobs have ended: no new job is accepted, the reserve is freed and the device client is closed.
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

// round is one round of the main loop; it reports that the engine is to stop. A panic in a round is a bug of the engine, and a
// server that exits breaks every request in flight and every later one (the node agent does not restart it): outside the tests it
// is logged and handled like a failed device call, which brings the engine back to a known state.
func (e *Engine) round() (stop bool) {
	defer func() {
		if r := recover(); r != nil {
			if e.cfg.CheckInvariants {
				panic(r)
			}
			e.log.Error("engine panic", "panic", r, "stack", string(debug.Stack()))
			func() {
				defer func() { _ = recover() }()
				e.onFailure("round", fmt.Errorf("panic: %v", r))
			}()
			e.faulted = true
			stop = false
		}
	}()
	if e.aborted() {
		return true
	}
	if e.faulted {
		e.recover()
		return false
	}
	e.dropCancelled() // jobs of the batch that Cancel has marked, also those marked while the batch was being formed
	e.flushRetired()  // CloseSeq of the sequences that ended, then their blocks to the reserve or back to the pool
	if e.faulted {
		return false
	}
	e.serveFlushes()
	if e.faulted {
		return false
	}
	e.checkInvariants()
	if e.stopping() {
		return true
	}
	if e.cfg.Continuous {
		e.continuousRound()
		return false
	}
	if len(e.batch) == 0 {
		if !e.formBatch() && !e.faulted {
			e.waitIdle()
		}
		return false // a new batch first goes round the loop: the jobs cancelled while it was formed never reach a Step
	}
	p := e.buildStep()
	if len(p.ents) == 0 { // cannot happen: a batch always has an entry for the Step
		e.onFailure("Step", errors.New("engine bug: a Step without entries"))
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

// stopping: Close was called and no job is left, or the engine was aborted.
func (e *Engine) stopping() bool {
	if e.aborted() {
		return true
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.closing && len(e.byID) == 0
}

// finish runs when the loop ends: jobs that are left (only after an abort) fail, the reserve goes back to the pool, the client closes.
func (e *Engine) finish() {
	e.abortAll()
	if e.cfg.Prefix {
		e.reserve = append(e.reserve, e.cache.Flush()...)
	}
	if !e.faulted && !e.aborted() && e.started.Load() && len(e.reserve) > 0 {
		ctx, cancel := e.callCtx(e.cleanupTimeout)
		if _, err := e.dev.FreeBlocks(ctx, e.reserve, e.epoch); err != nil {
			e.log.Warn("the reserve could not be freed at exit", "err", err)
		}
		cancel()
		e.reserve = e.reserve[:0]
	}
	e.publishHeld()
	e.loaded.Store(false)
	if err := e.dev.Close(); err != nil {
		e.log.Warn("closing the device client", "err", err)
	}
}

// abortAll fails every job that is left: nobody will serve it.
func (e *Engine) abortAll() {
	for _, r := range slices.Clone(e.batch) {
		e.fail(r)
	}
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

// dropCancelled takes the cancelled jobs off the batch: the sequence is closed and the blocks go back (flushRetired).
func (e *Engine) dropCancelled() {
	for _, r := range slices.Clone(e.batch) {
		if r.cancelled.Load() {
			e.retire(r, retireCancelled)
		}
	}
}

// retire ends a job whose device state is intact: its sequence is to be closed and its blocks to be released (the reserve takes
// them first). The blocks stop belonging to the job in this one assignment, so a block is never released twice.
func (e *Engine) retire(r *req, why retireReason) {
	if r.seq != 0 {
		e.closeList = append(e.closeList, r.seq)
	}
	e.freeList = append(e.freeList, e.releaseBlocks(r.blocks)...)
	r.seq, r.blocks = 0, nil
	e.log.Debug("job ended", "id", r.id, "tag", r.job.Tag, "tokens", r.n, "cancelled", why == retireCancelled)
	e.detach(r)
}

// forget ends a job that has nothing on the device any more (after a fault, or when the blocks were handed on elsewhere): neither
// the sequence is closed nor the blocks released.
func (e *Engine) forget(r *req) {
	r.seq, r.blocks = 0, nil
	e.detach(r)
}

// fail ends a job with an error event.
func (e *Engine) fail(r *req) {
	e.send(r, shared.Event{Err: shared.ErrDevice, At: time.Now()})
	e.forget(r)
}

// detach takes the job off the batch and the table of jobs and closes its event channel. A job that no Step has included was
// still counted in the queue depth.
func (e *Engine) detach(r *req) {
	if i := slices.Index(e.batch, r); i >= 0 {
		e.batch = slices.Delete(e.batch, i, i+1)
	}
	e.locked(func() { e.dropLocked(r) })
}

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

// requeue puts jobs back at the head of the queue in their original order. They have nothing on the device (or it was lost);
// the attempt state is cleared and the job keeps its tag and seed. A job that was cancelled meanwhile is dropped.
func (e *Engine) requeue(ms []*req) {
	if len(ms) == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	back := make([]*req, 0, len(ms)+len(e.queue))
	for _, r := range ms {
		if i := slices.Index(e.batch, r); i >= 0 {
			e.batch = slices.Delete(e.batch, i, i+1)
		}
		if r.cancelled.Load() {
			r.seq, r.blocks = 0, nil
			e.dropLocked(r)
			continue
		}
		r.resetAttempt()
		r.queued = true
		back = append(back, r)
	}
	e.queue = append(back, e.queue...)
}

// ---- blocks and sequences that ended ----

// held is the number of blocks the engine holds on the device: the reserve, the blocks of the jobs and those waiting to be released.
func (e *Engine) held() int {
	if e.cfg.Prefix {
		return e.kvTotal - e.deviceFree
	}
	n := len(e.reserve) + len(e.freeList)
	for _, r := range e.batch {
		n += len(r.blocks)
	}
	return n
}

func (e *Engine) publishHeld() { e.obs.SetKVBlocksUsed(e.held()) }

// flushRetired closes the sequences that ended this round, then gives their blocks to the reserve (up to its cap) and the rest
// back to the pool. Any error puts the engine on the way to a Reset.
func (e *Engine) flushRetired() {
	if len(e.closeList) > 0 {
		ctx, cancel := e.callCtx(e.cleanupTimeout)
		_, err := e.dev.CloseSeq(ctx, e.closeList)
		cancel()
		if err != nil {
			e.onFailure("CloseSeq", err)
			return
		}
		e.closeList = e.closeList[:0]
	}
	if len(e.freeList) > 0 {
		take := min(max(e.reserveCap-len(e.reserve), 0), len(e.freeList))
		e.reserve = append(e.reserve, e.freeList[:take]...)
		e.freeList = e.freeList[take:]
		if len(e.freeList) > 0 {
			ctx, cancel := e.callCtx(e.cleanupTimeout)
			resp, err := e.dev.FreeBlocks(ctx, e.freeList, e.epoch)
			cancel()
			if err != nil {
				e.onFailure("FreeBlocks", err)
				return
			}
			e.deviceFree = int(resp.BlocksFree)
			e.freeList = e.freeList[:0]
		}
	}
	e.publishHeld()
}

// serveFlushes answers the flush requests: the reserve goes back to the pool and the engine says how many blocks it still holds
// (those of the jobs that run). After a fault it recovers first and answers then.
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
	if e.cfg.Prefix {
		e.reserve = append(e.reserve, e.cache.Flush()...)
	}
	if len(e.reserve) > 0 {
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
	wait := max(e.cfg.IdlePoll-time.Since(e.lastPoll), time.Millisecond)
	t := time.NewTimer(wait)
	e.parked.Store(true)
	defer e.parked.Store(false)
	select {
	case <-e.kick:
		t.Stop()
		e.mu.Lock()
		waiting := len(e.queue) > 0
		e.mu.Unlock()
		if waiting { // woke from idle: let requests that arrive almost together join the same batch
			e.sleep(e.cfg.FormWindow)
		}
	case fr := <-e.flushCh:
		t.Stop()
		e.pendingFlush = append(e.pendingFlush, fr)
	case <-t.C:
	case <-e.rootCtx.Done():
		t.Stop()
		return
	}
	if time.Since(e.lastPoll) >= e.cfg.IdlePoll {
		e.pollDevice()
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
