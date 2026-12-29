package dev

import (
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"infracraftbench/simaccel/daemon/internal/eventlog"
	"infracraftbench/simaccel/daemon/internal/sac"
	"infracraftbench/simaccel/daemon/internal/timing"
	"infracraftbench/simaccel/daemon/internal/weights"
)

type opKind uint8

const (
	opStep opKind = 1
	opLoad opKind = 2
)

type cause uint8

const (
	causeNone cause = iota
	causeReset
	causeFault
)

// op is the operation in flight (a Step or a load), as the daemon sees it. The core knows the same fact as "step in
// flight" or "load in flight"; op adds the time, the sleeper's state and the cause when it is dropped. All fields
// except state are guarded by the device lock.
type op struct {
	kind     opKind
	id       uint64 // step_id or load_id
	epoch    uint64
	tAccept  int64
	deadline int64
	state    atomic.Int32 // timing.Running, Hung, Dropped
	wake     *timing.Wake
	cause    cause
	rec      *LoadedRec // a load: its record, which a Reset or a fault ends as failed
}

type qresult struct {
	v  any
	st *Status // not nil: the call did not run, this is its status
}

type qitem struct {
	ctx    context.Context
	isStep bool
	run    func() any // runs with the device lock held, from the drain goroutine; must not block
	done   chan qresult
	tEnq   int64
	// abandoned is set (under the device lock) by a handler whose RPC ended while the call waited and which has not
	// been run yet; the drain drops it. A call that has run is applied completely and its handler takes the result.
	abandoned bool
}

// RPC indexes of the counters.
const (
	RPCGetDeviceInfo = iota
	RPCLoadModel
	RPCUnloadModel
	RPCAllocBlocks
	RPCFreeBlocks
	RPCOpenSeq
	RPCCloseSeq
	RPCStep
	RPCGetStats
	RPCReset
	RPCLoadLoRA
	RPCUnloadLoRA
	RPCExportKV
	RPCImportKV
	RPCReleaseExport
	NumRPC
)

// RPCNames are the names of the RPCs in the order of the indexes.
var RPCNames = [NumRPC]string{"GetDeviceInfo", "LoadModel", "UnloadModel", "AllocBlocks", "FreeBlocks", "OpenSeq",
	"CloseSeq", "Step", "GetStats", "Reset", "LoadLoRA", "UnloadLoRA", "ExportKV", "ImportKV", "ReleaseExport"}

type rpcCounter struct{ calls, errors, cpuNs, wallNs, lockWaitNs atomic.Uint64 }

// Counters are the numbers that only the admin interface reads.
type Counters struct {
	MaxTagsHits, MaxTagsFirstHit, MaxTagsLastHit atomic.Uint64
	QueueFull, RateLimited                       atomic.Uint64
	QueueDepthMax                                atomic.Uint32
	QueuedDropped, QueuedAborted                 atomic.Uint64
	OpsAbortedReset, OpsAbortedFault             atomic.Uint64
	StepsLateOver1ms, StepsCompleted             atomic.Uint64
	ModelFilesRejected                           atomic.Uint64
	BadWeights, LoadsLate, WeightsChecks         atomic.Uint64 // interface 0.2: loads refused with BAD_WEIGHTS, loads that outlasted their model, checks by the helper
	// interface 0.3: exports released by a call or an import, and dropped by a Reset, a fault or a Wipe; imports that ended without
	// writing, and those cancelled while they waited for the links; bytes written by imports and their time on the links
	ExportsReleased, ExportsDropped, ImportsFailed, ImportsCancelled, ImportBytes, XferNs atomic.Uint64
	rpc                                                                                   [NumRPC]rpcCounter
}

// Device is one simulated accelerator.
type Device struct {
	cfg  Config
	core *sac.Device
	log  *eventlog.Writer
	lg   *slog.Logger

	L        sync.Mutex // the device lock: guards core, cur, queue, draining, loaded, loras, recs, faults
	cur      *op
	queue    []*qitem
	draining bool
	loaded   []sac.ModelInfo
	loras    []sac.LoraInfo
	recs     []*LoadedRec // the loads and unloads of models and adapters (loaded.go)
	// recsTruncated: history older than historyLimit records has been dropped
	recsTruncated bool
	slow          float64 // effective SLOW factor, 1 if none
	hangN         int     // active HANG faults
	faults        []*fault
	nextID        uint64

	snap   atomic.Pointer[Snapshot]
	queued atomic.Int32

	rejLog rejectedLoadLimiter
	gate   chan struct{} // see lockNew
	kv     kvState       // KV export and import (kv.go)
	timer  *devTimer
	lim    limiter
	Ctr    Counters
	closed atomic.Bool
	// the shape of the limits, fixed at creation
	maxQueued uint32
}

// New creates the device. The salt in cfg.Core is used and the caller should wipe its copy.
func New(cfg Config) (*Device, error) {
	if cfg.Fabric == nil {
		cfg.Core.MaxExports, cfg.Core.MaxImports = 0, 0 // no link: ExportKV, ImportKV and ReleaseExport answer FEATURE
		cfg.Core.MaxExportBlocks, cfg.Core.MaxImportBlocks = 0, 0
	}
	core, err := sac.NewDevice(cfg.Core, cfg.Vocab)
	if err != nil {
		return nil, fmt.Errorf("sac_dev_create: %v", err)
	}
	if cfg.Models == nil {
		cfg.Models = BuiltinTable()
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Verifier == nil {
		cfg.Verifier = &weights.Verifier{}
	}
	cfg.Core.Salt = [16]byte{}
	d := &Device{cfg: cfg, core: core, log: cfg.Log, lg: cfg.Logger, slow: 1, maxQueued: cfg.MaxQueuedCalls, gate: make(chan struct{}, GateSize)}
	d.lim.init(cfg.MaxNonStepRate)
	d.initKV()
	if cfg.DedicatedTimer {
		d.timer = newDevTimer()
	}
	d.L.Lock()
	d.refreshLocked(true)
	d.L.Unlock()
	return d, nil
}

// Shutdown aborts the operation in flight and every waiting call and makes every later call fail with ABORTED; the
// core device stays alive until Destroy, so that handlers that are still running can finish.
func (d *Device) Shutdown() {
	d.L.Lock()
	d.closed.Store(true)
	if d.cur != nil {
		d.cur.cause = causeReset
		d.cur.state.Store(timing.Dropped)
		d.cur.wake.Signal()
		d.cur = nil
	}
	for _, it := range d.queue {
		st := resetted
		it.done <- qresult{st: &st}
	}
	d.queue = nil
	d.queued.Store(0)
	for _, st := range d.kv.imports {
		d.dropImportLocked(st, dropReset)
	}
	d.kv.ready = nil
	d.L.Unlock()
}

// Destroy frees the core device. No call may be made afterwards.
func (d *Device) Destroy() {
	d.Shutdown()
	d.stopKV()
	time.Sleep(20 * time.Millisecond) // a handler that is waking up still looks at its operation under the lock
	d.L.Lock()
	d.core.Close()
	d.L.Unlock()
	if d.timer != nil {
		d.timer.stop()
	}
}

// Close is Shutdown followed by Destroy.
func (d *Device) Close() { d.Destroy() }

// Config returns the configuration (the salt is empty).
func (d *Device) Config() Config { return d.cfg }

// Snapshot returns the current snapshot (never nil).
func (d *Device) Snapshot() *Snapshot { return d.snap.Load() }

// QueuedCalls returns the number of calls waiting for the device.
func (d *Device) QueuedCalls() uint32 { return uint32(d.queued.Load()) }

// refreshLocked replaces the snapshot; models also re-reads the model list.
func (d *Device) refreshLocked(models bool) {
	if models {
		d.loaded = d.core.Models()
		d.loras = d.core.Loras()
	}
	s := &Snapshot{Info: d.core.Info(), Stats: d.core.Stats(), Loaded: d.loaded, Loras: d.loras, KV: d.core.KVStats()}
	if d.cur != nil {
		if d.cur.kind == opStep {
			s.StepAccept = d.cur.tAccept
		} else {
			s.LoadAccept = d.cur.tAccept
		}
	}
	d.snap.Store(s)
}

// st converts a core error to a Status and notes the effect of a DEVICE_ERROR fault on a call it fails.
func (d *Device) st(e *sac.Err) Status {
	if e.Code == sac.ErrDevice && e.Reason == sac.ReasonFaulted {
		d.noteEffectLocked(FaultDeviceError)
	}
	return fromErr(e)
}

// GateSize is how many calls that are new to the device may wait for the device lock at the same time (see lockNew).
const GateSize = 16

// lockNew takes the device lock for a call that has just arrived (a Step or a call that changes state). At most GateSize
// such calls wait for the lock at a time; the others wait here, in arrival order, and cost a parked goroutine each. So a
// flood of calls (a retry loop, thousands of streams) cannot put thousands of waiters in front of the end of the Step
// in flight, which needs the lock too: that end waits behind at most GateSize callers, each of whom holds the lock
// for a few microseconds. The end of a Step or of a load, Reset, faults and the admin plane take the lock directly.
// ok is false if the context ended while the call waited here; the call then has had no effect.
func (d *Device) lockNew(ctx context.Context) (ok bool) {
	select {
	case d.gate <- struct{}{}:
	case <-ctx.Done():
		return false
	}
	d.L.Lock()
	<-d.gate
	return true
}

// AllowNonStep takes one token of the rate limit for calls other than Step.
func (d *Device) AllowNonStep() bool {
	if d.lim.allow() {
		return true
	}
	d.Ctr.RateLimited.Add(1)
	return false
}

// Count adds one finished call to the counters of its RPC.
func (d *Device) Count(rpc int, code int32, wallNs, cpuNs, lockWaitNs int64) {
	c := &d.Ctr.rpc[rpc]
	c.calls.Add(1)
	if code != sac.OK {
		c.errors.Add(1)
	}
	if wallNs > 0 {
		c.wallNs.Add(uint64(wallNs))
	}
	if cpuNs > 0 {
		c.cpuNs.Add(uint64(cpuNs))
	}
	if lockWaitNs > 0 {
		c.lockWaitNs.Add(uint64(lockWaitNs))
	}
}

// RPCCounters returns calls, errors, cpu, wall and lock wait of an RPC.
func (d *Device) RPCCounters(rpc int) (calls, errors, cpuNs, wallNs, lockWaitNs uint64) {
	c := &d.Ctr.rpc[rpc]
	return c.calls.Load(), c.errors.Load(), c.cpuNs.Load(), c.wallNs.Load(), c.lockWaitNs.Load()
}

// ---------------------------------------------------------------------------------------------------------------
// The queue

// busyLocked reports whether a call that changes state must wait: an operation is in flight, or earlier calls are
// still waiting (they are being applied right now, or an operation they started is running).
func (d *Device) busyLocked() bool { return d.cur != nil || len(d.queue) > 0 || d.draining }

// enqueueLocked puts a call in the queue; ok is false (and the caller answers QUEUE_FULL) if it is full.
func (d *Device) enqueueLocked(ctx context.Context, isStep bool, run func() any) (*qitem, bool) {
	if uint32(len(d.queue)) >= d.maxQueued {
		d.Ctr.QueueFull.Add(1)
		return nil, false
	}
	it := &qitem{ctx: ctx, isStep: isStep, run: run, done: make(chan qresult, 1), tEnq: timing.Now()}
	d.queue = append(d.queue, it)
	n := d.queued.Add(1)
	for {
		m := d.Ctr.QueueDepthMax.Load()
		if uint32(n) <= m || d.Ctr.QueueDepthMax.CompareAndSwap(m, uint32(n)) {
			break
		}
	}
	return it, true
}

// submit runs a call that changes state (everything but Step, Reset and the two snapshot reads) as the rules of
// "Ordering and waiting" say: at once if nothing is in flight and nothing waits, else after everything that came
// before it. run is called with the device lock held and returns the result; fail makes a result from a Status
// (QUEUE_FULL, ABORTED). ok is false if the RPC's context ended while the call waited; the call was then either
// dropped or will be dropped when its turn comes (a call that has started is applied completely).
func submit[T any](d *Device, ctx context.Context, rpc int, run func() T, fail func(Status) T) (res T, ok bool) {
	timed := run
	if d.cfg.CPUAttribution {
		timed = func() T {
			runtime.LockOSThread()
			c0 := timing.ThreadCPU()
			r := run()
			d.Ctr.rpc[rpc].cpuNs.Add(uint64(timing.ThreadCPU() - c0))
			runtime.UnlockOSThread()
			return r
		}
	}
	t0 := timing.Now()
	if !d.lockNew(ctx) {
		return res, false
	}
	d.Ctr.rpc[rpc].lockWaitNs.Add(uint64(timing.Now() - t0))
	if d.closed.Load() {
		d.L.Unlock()
		return fail(resetted), true
	}
	if !d.busyLocked() {
		res = timed()
		d.L.Unlock()
		return res, true
	}
	it, queued := d.enqueueLocked(ctx, false, func() any { return timed() })
	d.L.Unlock()
	if !queued {
		return fail(queueFull), true
	}
	select {
	case r := <-it.done:
		if r.st != nil {
			return fail(*r.st), true
		}
		return r.v.(T), true
	case <-ctx.Done():
		d.L.Lock()
		select {
		case r := <-it.done: // it has run meanwhile: applied completely, and the caller finishes what it started
			d.L.Unlock()
			if r.st != nil {
				return fail(*r.st), true
			}
			return r.v.(T), true
		default:
			it.abandoned = true // not run yet: the drain drops it when its turn comes
			d.L.Unlock()
			return res, false
		}
	}
}

// drain applies the waiting calls in arrival order. It runs in its own goroutine, started by whoever ended the
// operation (Step, load, fault), so that the reply of that operation is not delayed by the calls behind it. The calls
// are applied back to back, each one's result handed to its handler as soon as it is ready; the lock is let go after a
// batch, so that a Reset or an arrival is never kept waiting for long.
func (d *Device) drain() {
	const batch = 32
	for {
		d.L.Lock()
		for n := 0; ; n++ {
			if d.closed.Load() || len(d.queue) == 0 || (!d.queue[0].isStep && d.cur != nil) {
				// nothing left, or the head is a call that must wait for the operation in flight; whoever ends that
				// operation starts the drain again
				d.draining = false
				d.L.Unlock()
				return
			}
			if n == batch {
				break
			}
			it := d.queue[0]
			d.queue[0] = nil
			d.queue = d.queue[1:]
			if len(d.queue) == 0 {
				d.queue = nil
			}
			d.queued.Add(-1)
			if it.abandoned || it.ctx.Err() != nil {
				d.Ctr.QueuedDropped.Add(1)
				st := mk(sac.ErrAborted, sac.ReasonUnspecified, "the call was cancelled while it waited")
				it.done <- qresult{st: &st}
				continue
			}
			it.done <- qresult{v: it.run()}
		}
		d.L.Unlock()
		runtime.Gosched()
	}
}

// opEndedLocked is called when the operation in flight has ended or was dropped: calls that waited for it can run.
func (d *Device) opEndedLocked() {
	if len(d.queue) > 0 && !d.draining {
		d.draining = true
		go d.drain()
	}
	if len(d.kv.ready) > 0 {
		go d.applyReady() // the images of the imports that waited for the operation are written, off the reply of the operation
	}
}

// ---------------------------------------------------------------------------------------------------------------
// The calls that are simple under the lock

// Alloc is AllocBlocks.
func (d *Device) Alloc(ctx context.Context, n uint32) (AllocResult, bool) {
	return submit(d, ctx, RPCAllocBlocks, func() AllocResult {
		blocks, e := d.core.Alloc(n)
		var r AllocResult
		if e != nil {
			r.Status = d.st(e)
		} else {
			r.Status, r.Blocks = ok(), blocks
		}
		d.refreshLocked(false)
		s := d.snap.Load()
		r.BlocksFree = s.Info.KVBlocksFree
		if e == nil {
			r.Epoch = s.Info.Epoch
		}
		return r
	}, func(s Status) AllocResult { return AllocResult{Status: s} })
}

// Free is FreeBlocks.
func (d *Device) Free(ctx context.Context, blocks []uint32, expectEpoch uint64) (FreeResult, bool) {
	return submit(d, ctx, RPCFreeBlocks, func() FreeResult {
		e := d.core.Free(blocks, expectEpoch)
		var r FreeResult
		if e != nil {
			r.Status = d.st(e)
		} else {
			r.Status = ok()
		}
		d.refreshLocked(false)
		r.BlocksFree = d.snap.Load().Info.KVBlocksFree
		return r
	}, func(s Status) FreeResult { return FreeResult{Status: s} })
}

// OpenSeq is OpenSeq.
func (d *Device) OpenSeq(ctx context.Context, specs []sac.SeqSpec) (OpenResult, bool) {
	return submit(d, ctx, RPCOpenSeq, func() OpenResult {
		before := d.core.TagCount()
		seqs, e := d.core.OpenSeqs(specs)
		var r OpenResult
		if e != nil {
			r.Status = d.st(e)
			if e.Reason == sac.ReasonTooManyTags {
				now := uint64(timing.Now())
				d.Ctr.MaxTagsHits.Add(1)
				d.Ctr.MaxTagsFirstHit.CompareAndSwap(0, now)
				d.Ctr.MaxTagsLastHit.Store(now)
			}
		} else {
			r.Status, r.Seqs = ok(), seqs
			defer func() { d.logOpenedLocked(specs, seqs, d.snap.Load().Info.Epoch) }()
			if after := d.core.TagCount(); after > before && d.log.Enabled() {
				// The log learns the name of a tag when the tag is created, so it is there before any event that uses
				// the id (a Step can only use the tag after this call has answered). The daemon keeps no copy.
				defs := make([]eventlog.Tag, 0, after-before)
				for id := before; id < after; id++ {
					name, _, _ := d.core.TagAt(id)
					defs = append(defs, eventlog.Tag{ID: id, Name: name})
				}
				d.log.Tags(defs)
			}
		}
		d.refreshLocked(false)
		r.Epoch = d.snap.Load().Info.Epoch
		return r
	}, func(s Status) OpenResult { return OpenResult{Status: s} })
}

// CloseSeq is CloseSeq.
func (d *Device) CloseSeq(ctx context.Context, seqs []uint64) (CloseResult, bool) {
	return submit(d, ctx, RPCCloseSeq, func() CloseResult {
		cl, un, e := d.core.CloseSeqs(seqs)
		var r CloseResult
		if e != nil {
			r.Status = d.st(e)
		} else {
			r.Status, r.Closed, r.Unknown = ok(), cl, un
			d.logClosedLocked(seqs, d.snap.Load().Info.Epoch)
		}
		d.refreshLocked(false)
		return r
	}, func(s Status) CloseResult { return CloseResult{Status: s} })
}

// Unload is UnloadModel.
func (d *Device) Unload(ctx context.Context, model uint32) (UnloadResult, bool) {
	return submit(d, ctx, RPCUnloadModel, func() UnloadResult {
		e := d.core.Unload(model)
		var r UnloadResult
		if e != nil {
			r.Status = d.st(e)
		} else {
			r.Status = ok()
			d.recUnloadLocked(KindModel, model, UnloadCall)
		}
		d.refreshLocked(e == nil)
		r.KVBlocksTotal = d.snap.Load().Info.KVBlocksTotal
		return r
	}, func(s Status) UnloadResult { return UnloadResult{Status: s} })
}

// Reset is Reset: it takes effect at once, drops the operation in flight and aborts every waiting call. It ends
// HANG faults (as a reset ends a hang) and keeps SLOW and LINK faults.
func (d *Device) Reset() ResetResult {
	d.L.Lock()
	defer d.L.Unlock()
	if st := d.resetLocked("Reset"); !st.OK() {
		return ResetResult{Status: st}
	}
	s := d.snap.Load()
	return ResetResult{Status: ok(), Epoch: s.Info.Epoch, KVBlocksTotal: s.Info.KVBlocksTotal, Loaded: s.Loaded}
}

// resetLocked is what a Reset does (the device lock is held): the core is reset, the operation in flight and the calls that
// wait are aborted, the faults that a Reset ends are over, and the snapshot is replaced.
func (d *Device) resetLocked(cause string) Status {
	previous := d.snap.Load().Info.Epoch
	d.dropKVLocked(cause, dropReset) // before the core forgets the exports: they are logged as released
	e := d.core.Reset()
	if e != nil {
		return d.st(e)
	}
	d.dropOpLocked(causeReset)
	for _, it := range d.queue {
		st := resetted
		it.done <- qresult{st: &st}
		d.Ctr.QueuedAborted.Add(1)
	}
	d.queue = nil
	d.queued.Store(0)
	d.endFaultsOnResetLocked()
	d.refreshLocked(true)
	if d.cfg.ObserveReset != nil {
		d.cfg.ObserveReset(timing.Now(), previous, d.snap.Load().Info.Epoch)
	}
	return ok()
}

// dropOpLocked marks the operation in flight as dropped (the core has dropped it already) and wakes its sleeper.
func (d *Device) dropOpLocked(c cause) {
	o := d.cur
	if o == nil {
		return
	}
	if o.rec != nil {
		reason := "ABORTED_BY_RESET"
		if c == causeFault {
			reason = "FAULT"
		}
		d.recFailLocked(o.rec, reason, 0)
	}
	o.cause = c
	o.state.Store(timing.Dropped)
	o.wake.Signal()
	d.cur = nil
	if c == causeFault {
		d.Ctr.OpsAbortedFault.Add(1)
	} else {
		d.Ctr.OpsAbortedReset.Add(1)
	}
}

func (o *op) status() Status {
	if o.cause == causeFault {
		return faultedSt
	}
	return resetted
}
