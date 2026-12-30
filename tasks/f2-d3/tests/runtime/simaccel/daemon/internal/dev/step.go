package dev

import (
	"context"
	"runtime"
	"sync"

	"infracraftbench/simaccel/daemon/internal/eventlog"
	"infracraftbench/simaccel/daemon/internal/sac"
	"infracraftbench/simaccel/daemon/internal/timing"
)

// Flags of eventlog.StepRecord.Flags.
const (
	StepFlagHang     = 1 // HANG was active when the Step started
	StepFlagSlow     = 2 // a SLOW factor was applied
	StepFlagNoSpin   = 4 // the busy-wait did not run (the wake-up was late, or there was nothing to wait for)
	maxCharged       = uint64(1) << 62
	columnLengthCode = sac.ReasonColumnLength
)

// charge is the wall time charged for a Step or a load: the modelled time times the time scale times the slowdown.
func charge(modelNs uint64, scale, slow float64) uint64 {
	if scale == 1 && slow == 1 {
		return modelNs
	}
	v := float64(modelNs)*scale*slow + 0.5
	if !(v >= 0) {
		return 0
	}
	if v >= float64(maxCharged) {
		return maxCharged
	}
	return uint64(v)
}

type stepTrace struct {
	tArrive, tAccept, tWake, tRelease int64
	lockWait, queueWait               int64
	compute                           int64 // thread CPU of the core calls and the bookkeeping under the lock
	cpu                               int64 // thread CPU of everything the handler measures (compute, and the wait without its busy-wait)
}

// addCompute notes the CPU time of a section that ran under the device lock.
func (tr *stepTrace) addCompute(v int64) {
	tr.compute += v
	tr.cpu += v
}

// cpuSpan measures the CPU time that a stretch of code takes on its thread (CLOCK_THREAD_CPUTIME_ID is per thread). The
// goroutine is pinned to its thread for the stretch only, which must be short and must not block: a goroutine that is
// pinned while it waits (for the device lock, say) holds an OS thread for the wait, and a flood of callers then needs
// a thread each.
type cpuSpan struct {
	c0 int64
	on bool
}

func (d *Device) spanStart() cpuSpan {
	if !d.cfg.CPUAttribution {
		return cpuSpan{}
	}
	runtime.LockOSThread()
	return cpuSpan{c0: timing.ThreadCPU(), on: true}
}

func (s cpuSpan) stop() int64 {
	if !s.on {
		return 0
	}
	v := timing.ThreadCPU() - s.c0
	runtime.UnlockOSThread()
	return v
}

type stepBegun struct {
	st         Status
	o          *op
	charged    uint64
	tokens     []uint32
	entryTag   []uint32
	entries    []sac.EntryInfo // what the logs need to know of the entries (only when the device writes logs)
	modelNs    uint64
	flags      uint32
	dBlocksHit uint64
	dBlocksCmp uint64
	dSlots     uint64
	tables     uint64
}

// rejectStepLocked answers a Step that finds an operation in flight or a faulted device: the core says BUSY
// (and counts it) or DEVICE_ERROR.
func (d *Device) rejectStepLocked() StepResult {
	e := d.core.StepReject()
	r := StepResult{Status: d.st(e)}
	d.refreshLocked(false)
	return r
}

// beginStepLocked is stages 1 to 5 of Step (the device lock is held): the checks of the columns that only the daemon
// can make, the core's begin, and the start of the clock.
func (d *Device) beginStepLocked(in *sac.StepIn, tr *stepTrace) *stepBegun {
	tr.tAccept = timing.Now()
	tr.queueWait = tr.tAccept - tr.tArrive - tr.lockWait
	if tr.queueWait < 0 {
		tr.queueWait = 0
	}
	sp := d.spanStart()
	defer func() { tr.addCompute(sp.stop()) }()
	snap := d.snap.Load()
	if d.cur != nil || snap.Info.State == sac.StateFaulted {
		return &stepBegun{st: d.rejectStepLocked().Status}
	}
	d.applyReadyImportsLocked() // an import whose transfer ended while the last operation was in flight is written before this Step
	n := len(in.Seq)
	if n > 0 {
		for _, c := range [...]struct{ field, n int }{{2, len(in.Flags)}, {3, len(in.Pos)}, {4, len(in.NIn)}, {5, len(in.Keep)}, {6, len(in.NAppend)}} {
			if c.n != n {
				return &stepBegun{st: Status{Code: sac.ErrInvalidArgument, Reason: columnLengthCode, Index: int32(c.field),
					Message: "a per-entry column does not have one item per entry"}}
			}
		}
	}
	wake, werr := timing.NewWake()
	if werr != nil {
		return &stepBegun{st: mk(sac.ErrInternal, sac.ReasonUnspecified, "no eventfd")}
	}
	out, e := d.core.StepBegin(in)
	if e != nil {
		wake.Close()
		st := d.st(e)
		d.refreshLocked(false)
		return &stepBegun{st: st}
	}
	b := &stepBegun{st: ok(), modelNs: out.TStepNs, dBlocksHit: out.DigestBlocksHit, dBlocksCmp: out.DigestBlocksComputed,
		dSlots: out.DigestSlotsHashed, tables: out.TablesBuilt}
	b.charged = charge(out.TStepNs, d.cfg.Core.TimeScale, d.slow)
	b.tokens = append([]uint32(nil), out.Token...)
	b.entryTag = append([]uint32(nil), out.EntryTag...)
	if d.log.Enabled() {
		// one core call for all entries: seed, sampling, adapter and release ids of the sequences (the records of the entries and
		// the release ids of the token events)
		b.entries, _ = d.core.StepEntries(out.StepID, n)
	}
	o := &op{kind: opStep, id: out.StepID, epoch: snap.Info.Epoch, tAccept: tr.tAccept, wake: wake}
	o.deadline = tr.tAccept + int64(b.charged)
	if d.cfg.NoWait {
		o.deadline = tr.tAccept
	}
	if d.hangN > 0 {
		o.state.Store(timing.Hung)
		b.flags |= StepFlagHang
		d.noteEffectLocked(FaultHang)
	}
	if d.slow > 1 {
		b.flags |= StepFlagSlow
		d.noteEffectLocked(FaultSlow)
	}
	d.cur = o
	b.o = o
	d.refreshLocked(false)
	return b
}

// Step is the Step call. ok is false if the RPC's context ended while the Step waited, before it began (for the lock or
// in the queue).
//
// The goroutine is not pinned to its thread while it waits for anything: a pinned goroutine that blocks holds an OS thread
// for the time, and the Go runtime aborts at 10,000 threads (a SUT with thousands of concurrent Steps, for instance a retry
// loop that answers BUSY with more Steps, would have killed the daemon). Only the stretches that measure the thread's CPU
// time, and the wait itself, are pinned.
func (d *Device) Step(ctx context.Context, in *sac.StepIn) (StepResult, bool) {
	tr := &stepTrace{tArrive: timing.Now()}
	r, ok := d.step(ctx, in, tr)
	c := &d.Ctr.rpc[RPCStep]
	c.cpuNs.Add(nonneg(tr.cpu))
	c.lockWaitNs.Add(nonneg(tr.lockWait))
	return r, ok
}

func (d *Device) step(ctx context.Context, in *sac.StepIn, tr *stepTrace) (StepResult, bool) {
	// begin: stage 1 of the processing order, then the rest
	if !d.lockNew(ctx) {
		return StepResult{}, false
	}
	tr.lockWait = timing.Now() - tr.tArrive
	var b *stepBegun
	switch {
	case d.closed.Load():
		d.L.Unlock()
		return StepResult{Status: resetted}, true
	case !d.log.Healthy():
		// A Step whose tokens cannot be logged would pass the causality check without a record; stop serving Steps instead.
		d.L.Unlock()
		return StepResult{Status: mk(sac.ErrInternal, sac.ReasonUnspecified, "the event log cannot be written")}, true
	case d.cur != nil || d.snap.Load().Info.State == sac.StateFaulted:
		// BUSY or FAULTED, from the core. The CPU time of rejected calls is counted: a flood of them shows in the counters.
		sp := d.spanStart()
		r := d.rejectStepLocked()
		tr.addCompute(sp.stop())
		d.L.Unlock()
		return r, true
	case d.busyLocked():
		// earlier calls are still waiting (or being applied): behind them, never before them
		it, queued := d.enqueueLocked(ctx, true, func() any { return d.beginStepLocked(in, tr) })
		d.L.Unlock()
		if !queued {
			return StepResult{Status: queueFull}, true
		}
		select {
		case r := <-it.done:
			if r.st != nil {
				return StepResult{Status: *r.st}, true
			}
			b = r.v.(*stepBegun)
		case <-ctx.Done():
			d.L.Lock()
			select {
			case r := <-it.done:
				// The drain has begun this Step meanwhile. A call that has started is applied completely, whatever the
				// client does: the Step goes on to its end here, and the reply is discarded by the transport.
				d.L.Unlock()
				if r.st != nil {
					return StepResult{Status: *r.st}, true
				}
				b = r.v.(*stepBegun)
			default:
				it.abandoned = true
				d.L.Unlock()
				return StepResult{}, false
			}
		}
	default:
		b = d.beginStepLocked(in, tr)
		d.L.Unlock()
	}
	if !b.st.OK() {
		return StepResult{Status: b.st}, true
	}
	o := b.o

	// stage 6: hold the reply until tAccept + charged
	res := d.wait(o)
	tr.tWake = res.TWake
	if d.timer == nil && d.cfg.CPUAttribution {
		tr.cpu += res.CPU - res.SpinCPU // the busy-wait is counted apart; with the timing thread the wait ran on that thread
	}

	// end: the reply is released
	t1 := timing.Now()
	d.L.Lock()
	tr.lockWait += timing.Now() - t1
	if res.Aborted || d.cur != o {
		st := o.status()
		faulted := o.cause == causeFault
		d.L.Unlock()
		if faulted {
			// Completed-entry logs cannot prove which request a fault interrupted.
			// Record the accepted entries on the trusted daemon diagnostic stream.
			for i, seq := range in.Seq {
				d.lg.Info("device fault interrupted step entry", "step_id", o.id, "epoch", o.epoch,
					"accept_ns", o.tAccept, "seq", seq, "pos", in.Pos[i], "n_in", in.NIn[i], "flags", in.Flags[i])
			}
		}
		o.wake.Close()
		return StepResult{Status: st}, true
	}
	sp := d.spanStart()
	n := len(in.Seq)
	shares, e := d.core.StepEnd(o.id, true, b.charged, n)
	if e != nil {
		// the core no longer knows this Step: it was dropped, and so is its reply
		d.cur = nil
		st := resetted
		if d.snap.Load().Info.State == sac.StateFaulted {
			st = faultedSt
		}
		d.refreshLocked(false)
		d.opEndedLocked()
		tr.addCompute(sp.stop())
		d.L.Unlock()
		o.wake.Close()
		return StepResult{Status: st}, true
	}
	tr.tRelease = timing.Now()
	events := make([]eventlog.TokenEvent, 0, n)
	haveEntries := len(b.entries) == n
	for i := 0; i < n; i++ {
		if in.Flags[i]&sac.StepNoSample != 0 {
			continue
		}
		ev := eventlog.TokenEvent{StepID: o.id, TProducedNs: uint64(tr.tRelease), Seq: in.Seq[i],
			Epoch: o.epoch, EntryChargedNs: shares[i], PosLast: in.Pos[i] + in.NIn[i] - 1, Token: b.tokens[i],
			TagID: b.entryTag[i]}
		if haveEntries {
			ev.ModelRelease, ev.LoraRelease = b.entries[i].ModelVersionID, b.entries[i].LoraVersionID
		}
		events = append(events, ev)
	}
	var entryRecs []eventlog.EntryRecord
	if d.log.Enabled() {
		// what holds for the life of a sequence is in its sequence record, and the epoch and the times in the step record
		entryRecs = make([]eventlog.EntryRecord, n)
		for i := range entryRecs {
			entryRecs[i] = eventlog.EntryRecord{StepID: o.id, Seq: in.Seq[i], Pos: in.Pos[i], NIn: in.NIn[i], Flags: in.Flags[i]}
		}
	}
	d.cur = nil
	d.refreshLocked(false)
	d.opEndedLocked()
	tr.addCompute(sp.stop())
	late := tr.tRelease - o.deadline
	flags := b.flags
	if !res.Spun {
		flags |= StepFlagNoSpin
	}
	target := o.deadline - timing.SpinWindow // when the coarse sleep was meant to return
	if target < tr.tAccept {
		target = tr.tAccept
	}
	wakeLate := tr.tWake - target
	if wakeLate < 0 {
		wakeLate = 0
	}
	rec := eventlog.StepRecord{StepID: o.id, Epoch: o.epoch, TAcceptNs: uint64(tr.tAccept), TWakeNs: uint64(tr.tWake),
		TReleaseNs: uint64(tr.tRelease), TStepModelNs: b.modelNs, ChargedNs: b.charged, LateNs: late, WakeLateNs: wakeLate,
		ComputeNs: nonneg(tr.compute), LockWaitNs: nonneg(tr.lockWait), RPCCPUNs: nonneg(tr.cpu), SpinCPUNs: nonneg(res.SpinCPU),
		DigestBlocksHit: b.dBlocksHit, DigestBlocksComputed: b.dBlocksCmp, DigestSlotsHashed: b.dSlots,
		NEntries: uint32(n), NSampled: uint32(len(events)), TablesBuilt: uint32(b.tables), Flags: flags,
		QueueWaitNs: nonneg(tr.queueWait)}
	// The records of the Step go to the log writer before the lock is let go. A call that waited for the Step (a CloseSeq, a Reset) is
	// applied after it, and its record must not be ahead of the records of the Step in the queue of the writer: a reader that goes by
	// the sequence records would meet the entries of a sequence that it has already seen closed.
	d.publish(events, entryRecs, rec)
	d.L.Unlock()
	o.wake.Close()

	d.Ctr.StepsCompleted.Add(1)
	if late > 1_000_000 {
		d.Ctr.StepsLateOver1ms.Add(1)
	}
	return StepResult{Status: ok(), Token: b.tokens, StepID: o.id, TStepNs: b.charged, Epoch: o.epoch}, true
}

func nonneg(v int64) uint64 {
	if v < 0 {
		return 0
	}
	return uint64(v)
}

// publish hands the events, the records of the entries and the record of a completed Step to the log writer, with the device lock
// held (it waits there if the writer is far behind, like the sequence records and the tag names). The names of the
// tags were handed over when the tags were created, by OpenSeq, so they are in the log before any event that uses them.
func (d *Device) publish(events []eventlog.TokenEvent, entries []eventlog.EntryRecord, rec eventlog.StepRecord) {
	if d.log == nil {
		return
	}
	d.log.PushStep(events, entries, rec) // one item of the queue: a rotation cannot split the records of a Step
}

// wait holds the Step until its deadline (or until it is dropped): on the handler's own locked thread, or, with
// Config.DedicatedTimer, on the device's timing thread, which wakes the handler through a channel at the deadline.
func (d *Device) wait(o *op) timing.Result {
	if d.timer == nil {
		if d.cfg.CPUAttribution {
			return timing.UntilCPU(o.deadline, o.wake, &o.state, timing.SpinWindow)
		}
		return timing.Until(o.deadline, o.wake, &o.state, timing.SpinWindow)
	}
	return d.timer.wait(o)
}

// devTimer is the dedicated timing thread of a device: one goroutine locked to its OS thread, with a timer slack of
// 1 ns, that performs the waits of the Steps one at a time (a device has at most one Step in flight).
type devTimer struct {
	jobs chan timerJob
	quit chan struct{}
	done chan struct{}
	once sync.Once
}

type timerJob struct {
	o   *op
	res chan timing.Result
}

func newDevTimer() *devTimer {
	t := &devTimer{jobs: make(chan timerJob), quit: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(t.done)
		runtime.LockOSThread()
		for {
			select {
			case j := <-t.jobs:
				j.res <- timing.Until(j.o.deadline, j.o.wake, &j.o.state, timing.SpinWindow)
			case <-t.quit:
				return
			}
		}
	}()
	return t
}

// wait hands the Step's wait to the timing thread and returns its result; after stop it returns an aborted wait
// (a handler that outlives the shutdown must not panic on a closed channel).
func (t *devTimer) wait(o *op) timing.Result {
	res := make(chan timing.Result, 1)
	select {
	case t.jobs <- timerJob{o, res}:
	case <-t.quit:
		return timing.Result{Aborted: true}
	}
	return <-res
}

// stop ends the timing thread once the wait it is in (if any) has ended: Shutdown wakes every wait first.
func (t *devTimer) stop() {
	t.once.Do(func() { close(t.quit) })
	<-t.done
}
