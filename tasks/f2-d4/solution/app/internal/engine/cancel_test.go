// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	pb "f2ref/internal/pb"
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
	release := gateStep(v, 1)
	defer release()
	v.start()
	a := v.job("a", 40, 6)
	ha := v.submit(a)
	v.waitFor("the first Step", func() bool { return v.dev.countOf("Step") == 1 })
	b := v.job("b", 40, 6)
	hb := v.submit(b) // queued until the Step ends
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
	v.checkEmpty()
}

// A job of the batch that is cancelled while a Step runs: no Step includes it afterwards, its sequence is closed in the next
// round, its blocks are free again, its event channel is closed. (This is the test that fails when the cancel path forgets the
// device state instead of releasing it.)
func TestCancelInBatch(t *testing.T) {
	v := newEnv(t)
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
	v.checkEmpty()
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
}

// All clients leave at once: one CloseSeq and one FreeBlocks serve them all. What they have written of their prompts stays in the cache.
func TestCancelWholeBatchAtOnce(t *testing.T) {
	v := newEnv(t)
	release := gateStep(v, 1)
	defer release()
	v.start()
	var js []*shared.Job
	for i := 0; i < 20; i++ {
		js = append(js, v.job("j-"+string(rune('a'+i)), 30+i, 200))
	}
	hs := v.submitTogether(js...)
	v.waitFor("the Step of the batch", func() bool { return v.dev.countOf("Step") == 1 })
	for _, h := range hs {
		v.eng.Cancel(h)
	}
	release()
	v.checkRest()
	calls := v.dev.callList()
	var tail []fcall
	for _, c := range calls[idx(calls, "Step", 1)+1:] {
		if c.op != "GetStats" {
			tail = append(tail, c)
		}
	}
	if len(tail) != 2 || tail[0].op != "CloseSeq" || len(tail[0].seqs) != 20 || tail[1].op != "FreeBlocks" {
		t.Fatalf("after the Step of the batch: %s; want one CloseSeq with 20 sequences, then one FreeBlocks", dump(tail))
	}
	v.checkEmpty()
}

// A job that is cancelled while its sequence is being opened never reaches a Step.
func TestCancelDuringAdmission(t *testing.T) {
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
	v.checkEmpty()
	if n := len(v.dev.steps()); n != 0 {
		t.Fatalf("%d Steps were sent for a job that was cancelled before its first Step", n)
	}
}

// A client that leaves while its job waits for memory: the job ends at once, not when it would get its place, and the device never sees
// it.
func TestCancelWhileWaitingForMemory(t *testing.T) {
	v := newEnv(t)
	v.dev.poolBlocks = 40
	release := gateStep(v, 3)
	defer release()
	v.start()
	runs, waits, next := v.job("runs", 400, 30), v.job("waits", 300, 5), v.job("next", 320, 5)
	hs := v.submitTogether(runs, waits, next)
	v.waitFor("the third Step", func() bool { return v.dev.countOf("Step") == 3 })
	v.eng.Cancel(hs[1])
	closedWithoutEvents(t, hs[1]) // the Step is still in flight
	release()
	v.checkEvents(runs, v.collect(hs[0]))
	v.checkEvents(next, v.collect(hs[2]))
	v.checkEmpty()
	if got := v.dev.openings(); len(got) != 2 || !slices.Equal(got[0], []string{"runs"}) || !slices.Equal(got[1], []string{"next"}) {
		t.Fatalf("OpenSeq calls %v", got)
	}
}

// A client that leaves while its job is preempted: the job ends at once with the tokens it had, gets no other place, and nothing is
// recomputed.
func TestCancelWhilePreempted(t *testing.T) {
	v := newEnv(t)
	v.dev.poolBlocks = 12
	release := gateStep(v, 18) // token 18 would need the seventh block of both jobs
	defer release()
	v.start()
	stays, leaves := v.job("stays", 80, 100), v.job("leaves", 80, 100)
	hs := v.submitTogether(stays, leaves)
	v.waitFor("the Step after the preemption", func() bool { return v.dev.countOf("Step") == 18 })
	if v.dev.seqOf("leaves") != 0 {
		t.Fatal("the younger job still has a sequence")
	}
	v.eng.Cancel(hs[1])
	got := v.collect(hs[1]) // the Step is still in flight
	release()
	v.checkEvents(stays, v.collect(hs[0]))
	v.checkEmpty()
	want := v.expected(leaves)[:17]
	if !slices.Equal(tokensOf(got), tokensOf(want)) || len(got) != len(want) || v.dev.producedFor("leaves") != len(want) {
		t.Fatalf("the job that was cancelled has the events %+v, want its first %d tokens", got, len(want))
	}
	if opened := v.dev.openings(); len(opened) != 1 || v.obs.preempted.Load() != 0 {
		t.Fatalf("OpenSeq calls %v, %d recomputations", opened, v.obs.preempted.Load())
	}
}

// A queue or a limit of the device that is full: the call is repeated until it is accepted, and no job notices.
func TestRefusedCallsAreRepeated(t *testing.T) {
	v := newEnv(t)
	full := func(op string) map[int]error {
		err := appError(op, pb.Code_LIMIT_EXCEEDED, pb.Reason_REASON_QUEUE_FULL, -1, "")
		return map[int]error{1: err, 2: err, 4: err}
	}
	v.dev.failOn["OpenSeq"], v.dev.failOn["AllocBlocks"] = full("OpenSeq"), full("AllocBlocks")
	v.cfg.IdlePoll = time.Hour // nothing but the engine itself brings it back to the jobs that wait
	v.start()
	for i := 0; i < 2; i++ {
		js := []*shared.Job{v.job(fmt.Sprintf("a-%d", i), 40, 6), v.job(fmt.Sprintf("b-%d", i), 50, 6)}
		for k, h := range v.submitTogether(js...) {
			v.checkEvents(js[k], v.collect(h))
		}
	}
	if n := v.dev.countOf("Reset"); n != 1 { // that of the start-up
		t.Fatalf("%d Resets: the engine took a full queue for a failure", n)
	}
}

// The engine asks only for blocks that it knows to be free. A device that has not got them does not fit the bookkeeping: the engine
// starts over from a Reset, and the jobs do not notice.
func TestOutOfMemoryStartsOver(t *testing.T) {
	v := newEnv(t)
	v.dev.failOn["AllocBlocks"] = map[int]error{1: appError("AllocBlocks", pb.Code_OUT_OF_MEMORY, pb.Reason_REASON_NO_FREE_BLOCKS, -1, "")}
	v.start()
	j := v.job("a", 40, 6)
	v.checkEvents(j, v.collect(v.submit(j)))
	if n := v.dev.resetCount(); n != 2 {
		t.Fatalf("%d Resets", n)
	}
	v.checkEmpty()
}

func TestOpenSeqRefusesOneJob(t *testing.T) {
	v := newEnv(t)
	v.start()
	a, bad, c := v.seeded("a", 30, 5, 1), v.seeded("bad tag", 30, 5, 2), v.seeded("c", 30, 5, 3)
	hh := v.submitTogether(a, bad, c)
	evsBad := v.collect(hh[1])
	if len(evsBad) != 1 || !errors.Is(evsBad[0].Err, shared.ErrDevice) {
		t.Fatalf("the refused job got %+v", evsBad)
	}
	v.checkEvents(a, v.collect(hh[0]))
	v.checkEvents(c, v.collect(hh[2]))
	if opens := v.dev.openings(); len(opens) != 2 || len(opens[0]) != 3 || !slices.Equal(opens[1], []string{"a", "c"}) {
		t.Fatalf("OpenSeq calls %v", opens)
	}
	v.checkEmpty()
}

// A flush while a job runs gives the free blocks back and answers with those that the job holds; the job goes on, and nothing of it is
// cached afterwards.
func TestFlushWhileJobsRun(t *testing.T) {
	v := newEnv(t)
	release := gateStep(v, 2)
	defer release()
	v.start()
	running := v.job("running", 40, 20)
	h := v.submit(running)
	v.waitFor("the Step that blocks", func() bool { return v.dev.countOf("Step") == 2 })
	held := make(chan int, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		n, err := v.eng.Flush(ctx)
		if err != nil {
			t.Error(err)
		}
		held <- n
	}()
	v.waitFor("the flush to arrive", func() bool { return len(v.eng.flushCh) == 1 })
	release()
	if n := <-held; n != 3 { // 41 tokens are written
		t.Fatalf("flush says %d blocks are held, want the 3 of the job that runs", n)
	}
	v.checkEvents(running, v.collect(h))
	if n := v.dev.countOf("AllocBlocks"); n != 2 { // the fourth block had to be taken again
		t.Fatalf("%d AllocBlocks calls, want 2", n)
	}
	if n := v.checkRest(); n != 0 {
		t.Fatalf("%d blocks are cached", n)
	}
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
