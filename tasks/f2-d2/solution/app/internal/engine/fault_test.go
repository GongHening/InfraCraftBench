// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "f2ref/internal/pb"
	"f2ref/internal/shared"
)

func isDeviceFailure(evs []shared.Event) bool {
	return len(evs) > 0 && evs[len(evs)-1].Err != nil && errors.Is(evs[len(evs)-1].Err, shared.ErrDevice)
}

// A DEVICE_ERROR on a Step: the jobs of the batch, those that were in a Step and those that were not, are opened again with their tag
// and their seed and get their whole output, a job that was cancelled meanwhile is dropped, the device is reset once, and the reserve
// of the old epoch is void.
func TestDeviceErrorOnStep(t *testing.T) {
	v := newEnv(t)
	v.cfg.PrefillChunk = 64 // the first Step has only the first job
	v.cfg.FormWindow = 50 * time.Millisecond
	v.cfg.IdlePoll = time.Hour
	v.start()
	warm := v.job("warm", 40, 8) // leaves blocks in the reserve
	v.checkEvents(warm, v.collect(v.submit(warm)))
	v.settle()
	resets := v.dev.resetCount()

	ready := make(chan struct{})
	var h3 *shared.Handle
	var loadedWhileRecovering atomic.Int32
	loadedWhileRecovering.Store(-1)
	k := v.dev.countOf("Step") + 1
	v.dev.before = func(ctx context.Context, op string, n int) {
		switch {
		case op == "Step" && n == k:
			<-ready
			v.eng.Cancel(h3) // j3 is cancelled while the Step that faults is on its way
		case op == "Reset" && n == 2:
			if v.eng.Loaded() {
				loadedWhileRecovering.Store(1)
			} else {
				loadedWhileRecovering.Store(0)
			}
		}
	}
	v.dev.injectFault("Step", k)
	j1, j2, j3 := v.seeded("j1", 64, 20, 11), v.seeded("j2", 100, 5, 22), v.seeded("j3", 100, 5, 33)
	hh := v.submitTogether(j1, j2, j3)
	h1, h2 := hh[0], hh[1]
	h3 = hh[2]
	close(ready)

	closedWithoutEvents(t, h3) // cancelled: not queued again
	v.checkEvents(j1, v.collect(h1))
	v.checkEvents(j2, v.collect(h2))
	if got := v.dev.resetCount(); got != resets+1 {
		t.Fatalf("%d Resets since the fault, want 1", got-resets)
	}
	if loadedWhileRecovering.Load() != 0 {
		t.Fatalf("Loaded() during the recovery: %d, want false", loadedWhileRecovering.Load())
	}
	v.waitFor("loaded again", v.eng.Loaded)
	specs := map[string][]*pb.SeqSpec{}
	for _, c := range v.dev.callList() {
		for _, s := range c.specs {
			specs[s.RequestTag] = append(specs[s.RequestTag], s)
		}
	}
	for _, j := range []*shared.Job{j1, j2} { // opened twice with the same tag and the same seed
		s := specs[j.Tag]
		if len(s) != 2 || !proto.Equal(s[0], s[1]) || s[0].Sampling.Seed != j.Sampling.Seed {
			t.Fatalf("OpenSeq specs of %s: %v", j.Tag, s)
		}
	}
	if n := len(specs["j3"]); n != 1 { // opened once, in the batch that faulted; not again after the recovery
		t.Fatalf("the cancelled job was opened %d times", n)
	}
	if a, s := v.settle(); s != 0 || a != (64+20-1+15)/16+(100+5-1+15)/16 {
		t.Fatalf("device holds %d blocks, %d sequences", a, s)
	}
	if v.flush() != 0 {
		t.Fatal("flush")
	}
	if a, _, _, _ := v.dev.snapshot(); a != 0 {
		t.Fatalf("%d blocks allocated after the flush", a)
	}
}

// A fault while the batch is being formed: nothing is on the device yet, the jobs are queued again and served after the recovery.
func TestDeviceErrorWhileFormingTheBatch(t *testing.T) {
	for _, op := range []string{"AllocBlocks", "OpenSeq"} {
		t.Run(op, func(t *testing.T) {
			v := newEnv(t)
			v.cfg.FormWindow = 30 * time.Millisecond
			v.dev.injectFault(op, 1)
			v.start()
			a, b := v.seeded("a", 50, 12, 5), v.seeded("b", 60, 12, 6)
			ha, hb := v.submit(a), v.submit(b)
			v.checkEvents(a, v.collect(ha))
			v.checkEvents(b, v.collect(hb))
			if v.dev.resetCount() != 2 { // start-up and recovery
				t.Fatalf("%d Resets", v.dev.resetCount())
			}
			var tags []string
			for _, c := range v.dev.callList() {
				if c.op == "OpenSeq" {
					for _, s := range c.specs {
						tags = append(tags, s.RequestTag)
					}
				}
			}
			want := []string{"a", "b"} // a call that the device refuses with a fault is not recorded
			if !slices.Equal(tags, want) {
				t.Fatalf("OpenSeq tags %v, want %v", tags, want)
			}
			if v.obs.qdepth.Load() != 0 {
				t.Fatalf("queue depth %d", v.obs.qdepth.Load())
			}
		})
	}
}

// A fault at every stage of a batch: while prompts are written, when the first job samples and the last has not begun, and when all of
// them decode. No job loses, repeats or changes a token, and the device samples every token once.
func TestGenerationsGoOnAfterADeviceError(t *testing.T) {
	for _, step := range []int{1, 2, 3, 5, 6, 7, 20, 45} {
		t.Run(fmt.Sprintf("step%d", step), func(t *testing.T) {
			v := newEnv(t)
			v.cfg.PrefillChunk = 64 // the prompts take the first six Steps
			v.cfg.FormWindow = 50 * time.Millisecond
			v.cfg.IdlePoll = time.Hour
			v.dev.injectFault("Step", step)
			v.start()
			js := []*shared.Job{v.job("greedy", 100, 60), v.seeded("seeded", 200, 45, 7), v.seeded("short", 30, 3, 8), v.seeded("one", 20, 1, 9)}
			total := 0
			for i, h := range v.submitTogether(js...) {
				evs := v.collect(h)
				v.checkEvents(js[i], evs)
				if got := v.dev.producedFor(js[i].Tag); got != len(evs) {
					t.Errorf("job %s: the device sampled %d tokens, the job has %d", js[i].Tag, got, len(evs))
				}
				total += len(evs)
			}
			if v.dev.resetCount() != 2 { // start-up and recovery
				t.Fatalf("%d Resets", v.dev.resetCount())
			}
			if v.obs.tokens.Load() != int64(total) || v.obs.qdepth.Load() != 0 {
				t.Fatalf("tokens generated %d, want %d; queue depth %d", v.obs.tokens.Load(), total, v.obs.qdepth.Load())
			}
		})
	}
}

// What the text stream holds back survives a fault: a character whose bytes come from both sides of it, and a stop string that begins
// before it and is completed after it.
func TestHeldBackTextSurvivesADeviceError(t *testing.T) {
	toks := []uint32{16 + 'a', 16 + 0xE4, 16 + 0xB8, 16 + 0xAD, 16 + 'x', 16 + 'c', 16 + 'd', 16 + 'e'}
	want := []string{"a", "", "", "中", "x", "", ""}
	for step := 1; step <= len(want); step++ {
		t.Run(fmt.Sprintf("step%d", step), func(t *testing.T) {
			v := newEnv(t)
			v.dev.setForced("text", toks...)
			v.dev.injectFault("Step", step)
			v.start()
			j := v.job("text", 30, 20)
			j.Stops = []string{"cd"}
			evs := v.collect(v.submit(j))
			v.checkEvents(j, evs)
			for i, ev := range evs {
				if ev.Text != want[i] {
					t.Fatalf("event %d has the text %q, want %q", i+1, ev.Text, want[i])
				}
			}
			if len(evs) != len(want) || v.dev.resetCount() != 2 {
				t.Fatalf("%d events, %d Resets", len(evs), v.dev.resetCount())
			}
		})
	}
}

// A client that leaves while the device is being recovered: its job, which waits to go on, is dropped at once and never gets back to
// the device; the other job goes on.
func TestCancelDuringRecovery(t *testing.T) {
	v := newEnv(t)
	v.cfg.FormWindow = 50 * time.Millisecond
	v.cfg.IdlePoll = time.Hour
	var leaving *shared.Handle
	v.dev.before = func(ctx context.Context, op string, n int) {
		if op == "Reset" && n == 2 {
			v.eng.Cancel(leaving)
		}
	}
	v.dev.injectFault("Step", 5)
	release := gateStep(v, 1) // the first Step waits until the test has the handles
	defer release()
	v.start()
	a, b := v.job("leaves", 40, 30), v.job("stays", 40, 30)
	hh := v.submitTogether(a, b)
	leaving = hh[0]
	release()
	v.checkEvents(b, v.collect(hh[1]))
	evs := v.collect(hh[0])
	if len(evs) != 4 || evs[3].Err != nil { // the tokens of the four Steps before the fault, and no failure
		t.Fatalf("the cancelled job got %d events, last %+v", len(evs), evs[len(evs)-1])
	}
	if got := v.dev.producedFor("leaves"); got != 4 {
		t.Fatalf("the device sampled %d tokens for the cancelled job, want 4", got)
	}
	if a, s := v.settle(); s != 0 || a != (40+30-1+15)/16 {
		t.Fatalf("device holds %d blocks, %d sequences", a, s)
	}
}

// A job that the device refuses again and again must not keep the engine from the others for ever: it is given up, and the job that was
// queued behind it is served.
func TestJobThatTheDeviceKeepsRefusingIsGivenUp(t *testing.T) {
	v := newEnv(t)
	refused := appError("Step", pb.Code_INVALID_ARGUMENT, pb.Reason_REASON_BAD_TOKEN, 0, "")
	v.dev.failOn["Step"] = map[int]error{}
	for n := 2; n <= 2+maxStalls; n++ {
		v.dev.failOn["Step"][n] = refused
	}
	release := gateStep(v, 1)
	defer release()
	v.start()
	bad, next := v.job("bad", 30, 8), v.job("next", 30, 8)
	hb := v.submit(bad)
	v.waitFor("the first Step", func() bool { return v.dev.countOf("Step") == 1 })
	hn := v.submit(next)
	release()
	evs := v.collect(hb)
	if len(evs) != 2 || !isDeviceFailure(evs) { // the token of the first Step, then the failure
		t.Fatalf("the job that the device refuses: %+v", evs)
	}
	v.checkEvents(next, v.collect(hn))
	if got := v.dev.resetCount(); got != 1+1+maxStalls {
		t.Fatalf("%d Resets", got)
	}
}

// A fault on the CloseSeq of a job that ended while another one still runs: the finished job has all its events, the other goes on.
func TestDeviceErrorOnCloseSeq(t *testing.T) {
	v := newEnv(t)
	v.cfg.FormWindow = 50 * time.Millisecond
	v.cfg.IdlePoll = time.Hour
	v.dev.injectFault("CloseSeq", 1)
	v.start()
	short, long := v.job("short", 30, 3), v.job("long", 30, 40)
	hh := v.submitTogether(short, long)
	hs, hl := hh[0], hh[1]
	v.checkEvents(short, v.collect(hs))
	v.checkEvents(long, v.collect(hl))
	if s, l := v.dev.producedFor("short"), v.dev.producedFor("long"); s != 3 || l != 40 {
		t.Fatalf("the device sampled %d and %d tokens, want 3 and 40", s, l)
	}
	after := v.job("after", 30, 5)
	v.checkEvents(after, v.collect(v.submit(after))) // the engine serves again
}

func TestDeviceErrorWhileIdle(t *testing.T) {
	v := newEnv(t)
	v.cfg.IdlePoll = 20 * time.Millisecond
	v.start()
	warm := v.job("warm", 40, 8)
	v.checkEvents(warm, v.collect(v.submit(warm)))
	v.settle()
	r0 := v.dev.resetCount()
	v.dev.FaultNow() // an injected DEVICE_ERROR on an idle device shows only in the state
	v.waitFor("the recovery", func() bool { return v.dev.resetCount() == r0+1 && v.eng.Loaded() })
	if a, s := v.settle(); a != 0 || s != 0 {
		t.Fatalf("after the recovery the device holds %d blocks and %d sequences", a, s)
	}
	if v.obs.kv.Load() != 0 {
		t.Fatalf("llm_kv_blocks_used %d after the recovery", v.obs.kv.Load())
	}
	j := v.seeded("after", 30, 6, 3)
	v.checkEvents(j, v.collect(v.submit(j)))
}

func TestFlushAfterAFaultRecoversFirst(t *testing.T) {
	v := newEnv(t)
	v.cfg.IdlePoll = time.Hour // the poll does not notice the fault
	v.start()
	warm := v.job("warm", 40, 8)
	v.checkEvents(warm, v.collect(v.submit(warm)))
	v.settle()
	r0 := v.dev.resetCount()
	v.dev.FaultNow()
	if n := v.flush(); n != 0 {
		t.Fatalf("flush says %d blocks are held", n)
	}
	if v.dev.resetCount() != r0+1 {
		t.Fatal("the flush did not recover the device first")
	}
	if a, _, _, _ := v.dev.snapshot(); a != 0 {
		t.Fatalf("%d blocks allocated", a)
	}
}

func TestSubmitIsAcceptedDuringRecovery(t *testing.T) {
	v := newEnv(t)
	v.cfg.IdlePoll = 20 * time.Millisecond
	gate := make(chan struct{})
	v.dev.before = func(ctx context.Context, op string, n int) {
		if op == "Reset" && n == 2 {
			select {
			case <-gate:
			case <-ctx.Done():
			}
		}
	}
	v.start()
	v.dev.FaultNow()
	v.waitFor("the recovery to begin", func() bool { return v.dev.countOf("Reset") == 2 })
	if v.eng.Loaded() {
		t.Fatal("Loaded() during the recovery")
	}
	if !v.eng.Started() {
		t.Fatal("Started() false during the recovery")
	}
	j := v.seeded("during", 30, 6, 4)
	h := v.submit(j)
	close(gate)
	v.checkEvents(j, v.collect(h))
	v.waitFor("loaded", v.eng.Loaded)
}

func TestRecoveryReloadsADroppedModel(t *testing.T) {
	v := newEnv(t)
	v.cfg.IdlePoll = 20 * time.Millisecond
	v.start()
	v.dev.resetDropsModel = true
	loads := v.dev.countOf("LoadModel")
	v.dev.FaultNow()
	v.waitFor("the model to be loaded again", func() bool { return v.dev.countOf("LoadModel") == loads+1 && v.eng.Loaded() })
	j := v.job("after", 30, 5)
	v.checkEvents(j, v.collect(v.submit(j)))
}

// ---- Step calls that go wrong in the transport ----

func TestStepBusyIsSentAgain(t *testing.T) {
	v := newEnv(t)
	v.dev.busyOn[1] = true
	v.start()
	j := v.job("a", 30, 6)
	v.checkEvents(j, v.collect(v.submit(j)))
	if n := v.dev.countOf("Step"); n != 6+1 {
		t.Fatalf("%d Step calls, want 7 (one BUSY)", n)
	}
	if v.dev.countOf("Reset") != 1 {
		t.Fatal("BUSY made the engine reset the device")
	}
}

func TestStepWithAnIndefiniteOutcomeIsSentAgainIdentical(t *testing.T) {
	v := newEnv(t)
	v.dev.loseReplyOn[3] = true // the device runs the third Step, the reply is lost
	v.start()
	j := v.seeded("a", 30, 8, 9)
	evs := v.collect(v.submit(j))
	v.checkEvents(j, evs)
	steps := v.dev.steps()
	if len(steps) != 8+1 || !proto.Equal(steps[2], steps[3]) {
		t.Fatalf("%d Steps; the third and the fourth must be identical", len(steps))
	}
	if got := v.dev.producedFor("a"); got != 8+1 { // the device counts the work twice
		t.Fatalf("the device produced %d tokens for the tag, want 9", got)
	}
	if v.obs.tokens.Load() != 8 { // the engine counts the tokens it received
		t.Fatalf("tokens generated %d, want 8", v.obs.tokens.Load())
	}
	if v.dev.countOf("Reset") != 1 {
		t.Fatal("a lost reply made the engine reset the device")
	}
}

func TestStepGivesUpAfterThreeResends(t *testing.T) {
	v := newEnv(t)
	for n := 2; n <= 5; n++ { // the Step and its three resends
		v.dev.loseReplyOn[n] = true
	}
	v.start()
	j := v.job("a", 30, 8)
	v.checkEvents(j, v.collect(v.submit(j))) // after the Reset the job goes on from the token it has
	if n := v.dev.countOf("Step"); n != 1+4+7 {
		t.Fatalf("%d Step calls, want the first, the 4 that were lost and 7 for the other tokens", n)
	}
	if v.dev.resetCount() != 2 {
		t.Fatalf("%d Resets", v.dev.resetCount())
	}
}

func TestStepRefusedByTheDeviceIsAnEngineBugAndResets(t *testing.T) {
	v := newEnv(t)
	v.dev.failOn["Step"] = map[int]error{2: appError("Step", pb.Code_INVALID_ARGUMENT, pb.Reason_REASON_TABLE_TOO_SHORT, 0, "")}
	v.start()
	j := v.job("a", 30, 8)
	v.checkEvents(j, v.collect(v.submit(j)))
	if v.dev.resetCount() != 2 {
		t.Fatalf("%d Resets", v.dev.resetCount())
	}
	if !strings.Contains(v.logs.String(), "device call failed") {
		t.Fatal("the refused Step was not logged")
	}
}

// ---- shutdown ----

func TestCloseDrainsAndFreesTheReserve(t *testing.T) {
	v := newEnv(t)
	v.cfg.FormWindow = 20 * time.Millisecond
	v.start()
	var js []*shared.Job
	var hs []*shared.Handle
	for i := 0; i < 5; i++ {
		j := v.seeded("job-"+string(rune('a'+i)), 30+i, 15, uint64(i+1))
		js = append(js, j)
		hs = append(hs, v.submit(j))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := v.eng.Close(ctx); err != nil { // returns after the jobs have ended
		t.Fatal(err)
	}
	for i, j := range js {
		v.checkEvents(j, v.collect(hs[i]))
	}
	if a, s, _, _ := v.dev.snapshot(); a != 0 || s != 0 {
		t.Fatalf("the device holds %d blocks and %d sequences after Close", a, s)
	}
	if !v.dev.closed.Load() {
		t.Fatal("the device client was not closed")
	}
	if _, err := v.eng.Submit(v.job("late", 30, 3)); !errors.Is(err, shared.ErrShuttingDown) {
		t.Fatalf("Submit after Close: %v", err)
	}
	if err := v.eng.Close(ctx); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := v.eng.Flush(ctx); !errors.Is(err, shared.ErrShuttingDown) {
		t.Fatalf("Flush after Close: %v", err)
	}
}

func TestCloseTimeoutAbortsTheDrain(t *testing.T) {
	v := newEnv(t)
	release := gateStep(v, 1) // the Step never returns until its context ends
	defer release()
	v.start()
	h := v.submit(v.job("a", 30, 5))
	v.waitFor("the Step", func() bool { return v.dev.countOf("Step") == 1 })
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := v.eng.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close: %v, want the deadline", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Close took %v", d)
	}
	evs := v.collect(h)
	if !isDeviceFailure(evs) {
		t.Fatalf("the job that was aborted: %+v", evs)
	}
	v.waitFor("the device client to be closed", v.dev.closed.Load)
}

func TestCloseDuringStartup(t *testing.T) {
	v := newEnv(t)
	v.dev.loaded0 = false
	v.dev.before = func(ctx context.Context, op string, n int) {
		if op == "LoadModel" {
			<-ctx.Done() // the load takes for ever
		}
	}
	e := v.build()
	e.Start()
	v.waitFor("LoadModel", func() bool { return v.dev.countOf("LoadModel") == 1 })
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := e.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close: %v", err)
	}
	v.waitFor("the device client to be closed", v.dev.closed.Load)
	if e.Started() {
		t.Fatal("started")
	}
}

func TestCloseWithoutStart(t *testing.T) {
	v := newEnv(t)
	e := v.build()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := e.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if !v.dev.closed.Load() {
		t.Fatal("device client not closed")
	}
}

func TestMetricsAtRest(t *testing.T) {
	v := newEnv(t)
	v.cfg.FormWindow = 20 * time.Millisecond
	v.dev.poolBlocks = 120 // two batches
	v.start()
	var js []*shared.Job
	var hs []*shared.Handle
	for i := 0; i < 6; i++ {
		j := v.job("m-"+string(rune('a'+i)), 300, 40) // 22 blocks each
		js = append(js, j)
		hs = append(hs, v.submit(j))
	}
	total := 0
	for i, j := range js {
		evs := v.collect(hs[i])
		v.checkEvents(j, evs)
		total += len(evs)
	}
	alloc, _ := v.settle()
	if v.obs.tokens.Load() != int64(total) {
		t.Fatalf("tokens generated %d, events %d", v.obs.tokens.Load(), total)
	}
	if v.obs.qdepth.Load() != 0 || v.obs.qmax.Load() < 5 {
		t.Fatalf("queue depth %d (max %d)", v.obs.qdepth.Load(), v.obs.qmax.Load())
	}
	if v.obs.kv.Load() != int64(alloc) { // quiescent: the gauge is what the device reports
		t.Fatalf("llm_kv_blocks_used %d, device %d", v.obs.kv.Load(), alloc)
	}
}

// A bug that panics in a round must not take the process down: outside the tests the engine logs it, fails the job that was in the
// Step, resets the device and goes on.
type panickyStream struct {
	shared.TextStream
	boom *atomic.Bool
}

func (s panickyStream) Push(tok uint32) string {
	if s.boom.CompareAndSwap(true, false) {
		panic("a bug in the stream")
	}
	return s.TextStream.Push(tok)
}

func TestPanicInARoundIsContained(t *testing.T) {
	v := newEnv(t)
	v.cfg.CheckInvariants = false // with the checks on, a panic is what the tests want to see
	var boom atomic.Bool
	boom.Store(true)
	v.cfg.NewStream = func(stops []string) shared.TextStream {
		return panickyStream{TextStream: newRefStream(v.tb, stops), boom: &boom}
	}
	v.start()
	a := v.job("a", 30, 5)
	if evs := v.collect(v.submit(a)); !isDeviceFailure(evs) {
		t.Fatalf("the job that was in the Step: %+v", evs)
	}
	v.waitFor("loaded again", v.eng.Loaded)
	b := v.job("b", 30, 5)
	v.checkEvents(b, v.collect(v.submit(b)))
	if !strings.Contains(v.logs.String(), "engine panic") {
		t.Fatal("the panic was not logged")
	}
	if a, s := v.settle(); s != 0 || a != (30+5-1+15)/16 {
		t.Fatalf("device holds %d blocks, %d sequences", a, s)
	}
}
