// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"f2ref/internal/shared"
)

// gateStep makes the nth Step of the device block until the returned function is called (or the call's context ends).
func gateStep(v *env, nth int) (release func()) {
	gate := make(chan struct{})
	prev := v.dev.before
	v.dev.before = func(ctx context.Context, op string, n int) {
		if prev != nil {
			prev(ctx, op, n)
		}
		if op == "Step" && n == nth {
			select {
			case <-gate:
			case <-ctx.Done():
			}
		}
	}
	var once atomic.Bool
	return func() {
		if once.CompareAndSwap(false, true) {
			close(gate)
		}
	}
}

func closedWithoutEvents(t *testing.T, h *shared.Handle) {
	t.Helper()
	select {
	case ev, ok := <-h.Events:
		if ok {
			t.Fatalf("the job got an event: %+v", ev)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the event channel of the cancelled job was not closed")
	}
}

func TestCancelQueued(t *testing.T) {
	v := newEnv(t)
	v.cfg.FormWindow = 20 * time.Millisecond
	release := gateStep(v, 1)
	defer release()
	v.start()
	a := v.job("a", 40, 6)
	ha := v.submit(a)
	v.waitFor("the first Step", func() bool { return v.dev.countOf("Step") == 1 })
	b := v.job("b", 40, 6)
	hb := v.submit(b) // queued behind the batch that runs
	v.waitFor("queue depth 1", func() bool { return v.obs.qdepth.Load() == 1 })
	v.eng.Cancel(hb)
	closedWithoutEvents(t, hb)
	if got := v.obs.qdepth.Load(); got != 0 { // the queue depth falls at once
		t.Fatalf("queue depth %d after the cancel", got)
	}
	v.eng.Cancel(hb) // idempotent
	release()
	v.checkEvents(a, v.collect(ha))
	for _, c := range v.dev.callList() {
		for _, s := range c.specs {
			if s.RequestTag == "b" {
				t.Fatal("the cancelled job reached the device")
			}
		}
	}
	if a, s := v.settle(); s != 0 || a != (40+6-1+15)/16 {
		t.Fatalf("device holds %d blocks, %d sequences", a, s)
	}
}

// A job of the batch that is cancelled while a Step runs: no Step includes it afterwards, its sequence is closed in the next
// round, its blocks go to the reserve, its event channel is closed. (This is the test that fails when the cancel path forgets the
// device state instead of releasing it.)
func TestCancelInBatch(t *testing.T) {
	v := newEnv(t)
	v.cfg.FormWindow = 50 * time.Millisecond
	v.cfg.IdlePoll = time.Hour
	release := gateStep(v, 1)
	defer release()
	v.start()
	a, b := v.job("a", 40, 30), v.job("b", 40, 30)
	hh := v.submitTogether(a, b)
	ha, hb := hh[0], hh[1]
	v.waitFor("the first Step", func() bool { return v.dev.countOf("Step") == 1 })
	seqA := v.dev.seqOf("a")
	if seqA == 0 {
		t.Fatal("job a has no sequence")
	}
	v.eng.Cancel(ha)
	release()
	v.checkEvents(b, v.collect(hb))
	evsA := v.collect(ha) // closed by the engine; the token of the Step in flight may have been delivered
	if len(evsA) > 1 {
		t.Fatalf("the cancelled job got %d events", len(evsA))
	}
	alloc, seqs := v.settle()
	if seqs != 0 {
		t.Fatalf("%d sequences left open on the device", seqs)
	}
	if want := 2 * ((40 + 30 - 1 + 15) / 16); alloc != want { // both jobs' blocks are in the reserve
		t.Fatalf("%d blocks allocated, want %d (the reserve)", alloc, want)
	}
	if n := v.dev.stepsWithSeq(seqA); n != 1 {
		t.Fatalf("the cancelled sequence is in %d Steps, want 1 (the one in flight)", n)
	}
	closed := false
	for _, c := range v.dev.callList() {
		if c.op == "CloseSeq" && slices.Contains(c.seqs, seqA) {
			closed = true
		}
	}
	if !closed {
		t.Fatal("the sequence of the cancelled job was never closed")
	}
	if got := v.dev.producedFor("a"); got != 1 { // only the Step in flight produced for a
		t.Fatalf("the device produced %d tokens for the cancelled job", got)
	}
	if v.obs.tokens.Load() != int64(v.dev.producedFor("a")+v.dev.producedFor("b")) { // the token of the cancelled job counts
		t.Fatalf("tokens generated %d, device produced %d", v.obs.tokens.Load(), v.dev.producedFor("a")+v.dev.producedFor("b"))
	}
	if n := v.flush(); n != 0 {
		t.Fatalf("flush: %d blocks held", n)
	}
	if a, _, _, _ := v.dev.snapshot(); a != 0 {
		t.Fatalf("%d blocks allocated after the flush", a)
	}
}

// The whole batch disconnects at once: one CloseSeq and one FreeBlocks serve them all.
func TestCancelWholeBatchAtOnce(t *testing.T) {
	v := newEnv(t)
	v.cfg.ReserveCap = 1 // the rest of the blocks go back to the pool in one call
	releaseBlocker := gateStep(v, 1)
	defer releaseBlocker()
	releaseBatch := gateStep(v, 2)
	defer releaseBatch()
	v.start()
	// a first job holds the engine in its Step while the twenty jobs queue up, so that they form one batch
	hb := v.submit(v.job("blocker", 30, 1))
	v.waitFor("the first Step", func() bool { return v.dev.countOf("Step") == 1 })
	var hs []*shared.Handle
	for i := 0; i < 20; i++ {
		hs = append(hs, v.submit(v.job("j-"+string(rune('a'+i)), 30+i, 200)))
	}
	releaseBlocker()
	v.collect(hb)
	v.waitFor("the Step of the batch", func() bool { return v.dev.countOf("Step") == 2 })
	for _, h := range hs {
		v.eng.Cancel(h)
	}
	releaseBatch()
	v.waitFor("idle", v.eng.Idle)
	v.waitFor("the engine to rest", v.eng.parked.Load)
	calls := v.dev.callList()
	var tail []fcall
	for _, c := range calls[idx(calls, "Step", 2)+1:] {
		if c.op != "GetStats" {
			tail = append(tail, c)
		}
	}
	if len(tail) != 2 || tail[0].op != "CloseSeq" || len(tail[0].seqs) != 20 || tail[1].op != "FreeBlocks" {
		t.Fatalf("after the Step of the batch: %s; want one CloseSeq with 20 sequences, then one FreeBlocks", dump(tail))
	}
	if a, s, _, _ := v.dev.snapshot(); a != 1 || s != 0 {
		t.Fatalf("the device holds %d blocks and %d sequences, want the 1 of the reserve and none", a, s)
	}
}

// A job that is cancelled while its sequences are being opened never reaches a Step.
func TestCancelDuringFormation(t *testing.T) {
	v := newEnv(t)
	entered, gate := make(chan struct{}), make(chan struct{})
	v.dev.before = func(ctx context.Context, op string, n int) {
		if op == "OpenSeq" && n == 1 {
			close(entered)
			select {
			case <-gate:
			case <-ctx.Done():
			}
		}
	}
	v.start()
	a := v.job("a", 40, 30)
	ha := v.submit(a)
	<-entered
	v.eng.Cancel(ha)
	close(gate)
	closedWithoutEvents(t, ha)
	alloc, seqs := v.settle()
	if seqs != 0 {
		t.Fatalf("%d sequences left open", seqs)
	}
	if want := (40 + 30 - 1 + 15) / 16; alloc != want {
		t.Fatalf("%d blocks allocated, want the %d of the reserve", alloc, want)
	}
	if n := len(v.dev.steps()); n != 0 {
		t.Fatalf("%d Steps were sent for a job that was cancelled before its first Step", n)
	}
	if v.obs.qdepth.Load() != 0 || !v.eng.Idle() {
		t.Fatalf("queue depth %d, idle %v", v.obs.qdepth.Load(), v.eng.Idle())
	}
}

// A job that waits for blocks and is cancelled meanwhile is dropped when it would go back to the queue.
func TestCancelWhileWaitingForBlocks(t *testing.T) {
	v := newEnv(t)
	ready := make(chan struct{})
	var h *shared.Handle
	v.dev.before = func(ctx context.Context, op string, n int) {
		if op == "AllocBlocks" && n == 1 {
			<-ready
			v.eng.Cancel(h)
		}
	}
	v.dev.injectOOM(1)
	v.start()
	h = v.submit(v.job("a", 40, 30))
	close(ready)
	closedWithoutEvents(t, h)
	v.waitFor("idle", v.eng.Idle)
	for _, c := range v.dev.callList() {
		if c.op == "OpenSeq" {
			t.Fatal("the cancelled job got a sequence")
		}
	}
	if v.obs.qdepth.Load() != 0 {
		t.Fatalf("queue depth %d", v.obs.qdepth.Load())
	}
	if a, s := v.settle(); a != 0 || s != 0 {
		t.Fatalf("device holds %d blocks, %d sequences", a, s)
	}
}

func TestOOMWaitsAndTriesAgain(t *testing.T) {
	v := newEnv(t)
	v.cfg.IdlePoll = 30 * time.Millisecond
	v.dev.injectOOM(1)
	v.dev.injectOOM(2)
	v.start()
	j := v.job("a", 40, 6)
	h := v.submit(j)
	v.checkEvents(j, v.collect(h))
	if n := v.dev.countOf("AllocBlocks"); n != 3 {
		t.Fatalf("%d AllocBlocks calls, want 3 (two refused)", n)
	}
	if v.dev.countOf("Reset") != 1 { // the start-up Reset only: out of memory is not a fault
		t.Fatal("the engine reset the device because of OUT_OF_MEMORY")
	}
}

func TestOOMDoesNotSpin(t *testing.T) {
	v := newEnv(t)
	v.cfg.IdlePoll = 50 * time.Millisecond
	for i := 1; i < 200; i++ {
		v.dev.injectOOM(i)
	}
	v.start()
	h := v.submit(v.job("a", 40, 6))
	time.Sleep(300 * time.Millisecond)
	if n := v.dev.countOf("AllocBlocks"); n > 12 {
		t.Fatalf("%d AllocBlocks calls in 300 ms: the engine spins", n)
	}
	v.eng.Cancel(h)
	closedWithoutEvents(t, h)
}

func TestOpenSeqRefusesOneJob(t *testing.T) {
	v := newEnv(t)
	v.cfg.FormWindow = 50 * time.Millisecond
	v.cfg.IdlePoll = time.Hour
	v.start()
	a, bad, c := v.seeded("a", 30, 5, 1), v.seeded("bad tag", 30, 5, 2), v.seeded("c", 30, 5, 3)
	hh := v.submitTogether(a, bad, c)
	ha, hb, hc := hh[0], hh[1], hh[2]
	evsBad := v.collect(hb)
	if len(evsBad) != 1 || !errors.Is(evsBad[0].Err, shared.ErrDevice) {
		t.Fatalf("the refused job got %+v", evsBad)
	}
	v.checkEvents(a, v.collect(ha))
	v.checkEvents(c, v.collect(hc))
	var opens [][]string
	for _, call := range v.dev.callList() {
		if call.op == "OpenSeq" {
			var tags []string
			for _, s := range call.specs {
				tags = append(tags, s.RequestTag)
			}
			opens = append(opens, tags)
		}
	}
	if len(opens) != 2 || len(opens[0]) != 3 || !slices.Equal(opens[1], []string{"a", "c"}) {
		t.Fatalf("OpenSeq batches %v", opens)
	}
	if v.obs.qdepth.Load() != 0 {
		t.Fatalf("queue depth %d", v.obs.qdepth.Load())
	}
	if n := v.flush(); n != 0 {
		t.Fatalf("flush: %d held", n)
	}
	if a, s := v.settle(); a != 0 || s != 0 {
		t.Fatalf("leak: %d blocks, %d sequences", a, s)
	}
}

func TestFlushIdle(t *testing.T) {
	v := newEnv(t)
	v.start()
	for i := 0; i < 3; i++ {
		j := v.job("j-"+string(rune('a'+i)), 40, 10)
		v.checkEvents(j, v.collect(v.submit(j)))
	}
	if a, _ := v.settle(); a == 0 {
		t.Fatal("the reserve is empty: the test checks nothing")
	}
	if n := v.flush(); n != 0 {
		t.Fatalf("flush says %d blocks are held", n)
	}
	if a, s := v.settle(); a != 0 || s != 0 {
		t.Fatalf("after the flush the device holds %d blocks and %d sequences", a, s)
	}
	if v.obs.kv.Load() != 0 {
		t.Fatalf("llm_kv_blocks_used %d after the flush", v.obs.kv.Load())
	}
	time.Sleep(100 * time.Millisecond) // the reserve is not refilled in the background
	if a, _, _, _ := v.dev.snapshot(); a != 0 {
		t.Fatalf("%d blocks allocated 100 ms after the flush", a)
	}
}

func TestFlushWhileJobsRun(t *testing.T) {
	v := newEnv(t)
	v.cfg.FormWindow = 20 * time.Millisecond
	release := gateStep(v, 11) // the first Step of the second job (the first job takes 10)
	defer release()
	v.start()
	// a first job leaves blocks in the reserve
	first := v.job("first", 40, 10)
	v.checkEvents(first, v.collect(v.submit(first)))
	v.settle()
	running := v.job("running", 40, 10)
	h := v.submit(running)
	v.waitFor("the Step that blocks", func() bool { return v.dev.countOf("Step") >= 11 })
	var held int
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		n, err := v.eng.Flush(ctx)
		held = n
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if want := (40 + 10 - 1 + 15) / 16; held != want { // the blocks of the running job stay
		t.Fatalf("flush says %d blocks are held, want the %d of the job that runs", held, want)
	}
	v.checkEvents(running, v.collect(h))
}

func TestFlushTimesOutWhenTheEngineIsBusy(t *testing.T) {
	v := newEnv(t)
	release := gateStep(v, 1)
	defer release()
	v.start()
	h := v.submit(v.job("a", 40, 3))
	v.waitFor("the Step that blocks", func() bool { return v.dev.countOf("Step") == 1 })
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := v.eng.Flush(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Flush: %v, want a timeout", err)
	}
	release()
	v.collect(h)
	if n := v.flush(); n != 0 { // a later flush works; the abandoned one answers into a buffered channel
		t.Fatalf("flush: %d held", n)
	}
}
