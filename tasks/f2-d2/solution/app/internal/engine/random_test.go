// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"f2ref/internal/shared"
)

// Random traffic against the fake device with cancels at random moments and injected device faults. The engine checks its own
// invariants at the start of every round (a violation panics); the test checks what clients see: a job that was neither cancelled
// nor hit by a fault gets exactly the output of the flat reference, every other job gets a correct beginning of it, and in the end
// nothing leaks on the device.
func TestRandomTraffic(t *testing.T) {
	for seed := int64(1); seed <= 6; seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) { randomTraffic(t, seed) })
	}
}

func randomTraffic(t *testing.T, seed int64) {
	rng := rand.New(rand.NewSource(seed))
	v := newEnv(t)
	v.dev.poolBlocks = 160 // 2560 tokens: several batches, jobs wait for blocks
	v.dev.eosEvery = 40
	v.cfg.FormWindow = 2 * time.Millisecond
	v.cfg.IdlePoll = 10 * time.Millisecond
	v.cfg.PrefillChunk = 256
	for i := 1; i <= 400; i++ { // the device refuses some allocations (out of memory)
		if rng.Intn(10) == 0 {
			v.dev.oomOn[i] = true
		}
	}
	for i := 1; i <= 2000; i++ { // some Steps get BUSY, some replies are lost
		switch rng.Intn(100) {
		case 0:
			v.dev.busyOn[i] = true
		case 1:
			v.dev.loseReplyOn[i] = true
		}
	}
	v.start()

	type rec struct {
		j         *shared.Job
		h         *shared.Handle
		cancelled bool
		evs       []shared.Event
	}
	const n = 100
	recs := make([]*rec, n)
	stopSets := [][]string{nil, nil, {"ab"}, {"xyz", "q"}, {"zz", "mmm", "k"}}
	for i := range recs {
		prompt := 4 + rng.Intn(400)
		maxTok := 1 + rng.Intn(50)
		j := v.seeded(fmt.Sprintf("r-%d-%d", seed, i), prompt, maxTok, rng.Uint64())
		if rng.Intn(4) == 0 {
			j.Sampling = shared.Sampling{} // greedy
		}
		j.Stops = stopSets[rng.Intn(len(stopSets))]
		if rng.Intn(20) == 0 {
			j.Tag = fmt.Sprintf("bad tag %d", i) // the device refuses this tag when the sequence is opened
		}
		recs[i] = &rec{j: j}
	}
	faults := 3
	stopFlush := make(chan struct{}) // a flush every few milliseconds meanwhile
	var fwg sync.WaitGroup
	fwg.Add(1)
	go func() {
		defer fwg.Done()
		for {
			select {
			case <-stopFlush:
				return
			case <-time.After(3 * time.Millisecond):
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				if _, err := v.eng.Flush(ctx); err != nil {
					t.Errorf("Flush: %v", err)
				}
				cancel()
			}
		}
	}()
	var wg sync.WaitGroup
	var mu sync.Mutex
	faultsDone := 0
	for i, r := range recs {
		wg.Add(1)
		delay := time.Duration(rng.Intn(60)) * time.Millisecond
		cancelAfter := time.Duration(-1)
		if rng.Intn(4) == 0 {
			cancelAfter = time.Duration(rng.Intn(30)) * time.Millisecond
		}
		go func(i int, r *rec) {
			defer wg.Done()
			time.Sleep(delay)
			h, err := v.eng.Submit(r.j)
			if err != nil {
				t.Errorf("Submit(%s): %v", r.j.Tag, err)
				return
			}
			r.h = h
			if cancelAfter >= 0 {
				time.AfterFunc(cancelAfter, func() {
					mu.Lock()
					r.cancelled = true
					mu.Unlock()
					v.eng.Cancel(h)
				})
			}
			timeout := time.After(60 * time.Second)
			for {
				select {
				case ev, ok := <-h.Events:
					if !ok {
						return
					}
					r.evs = append(r.evs, ev)
				case <-timeout:
					t.Errorf("job %s: timeout", r.j.Tag)
					return
				}
			}
		}(i, r)
	}
	for k := 0; k < faults; k++ {
		time.Sleep(time.Duration(10+rng.Intn(30)) * time.Millisecond)
		v.dev.FaultNow()
		faultsDone++
	}
	wg.Wait()
	close(stopFlush)
	fwg.Wait()
	if t.Failed() {
		return
	}

	failed := 0
	for _, r := range recs {
		mu.Lock()
		cancelled := r.cancelled
		mu.Unlock()
		want := v.expected(r.j)
		var toks []shared.Event
		var errEv *shared.Event
		for i := range r.evs {
			if r.evs[i].Err != nil {
				errEv = &r.evs[i]
				continue
			}
			toks = append(toks, r.evs[i])
		}
		for i, ev := range toks { // whatever the job got is a correct beginning of its output
			if i >= len(want) {
				t.Fatalf("job %s: %d events, the reference ends after %d", r.j.Tag, len(toks), len(want))
			}
			w := want[i]
			if ev.Index != w.Index || ev.Token != w.Token || ev.Text != w.Text || ev.Final != w.Final || ev.Finish != w.Finish {
				t.Fatalf("job %s: event %d is %+v, want %+v", r.j.Tag, i+1, ev, w)
			}
		}
		switch {
		case strings.HasPrefix(r.j.Tag, "bad tag"):
			if len(toks) != 0 || (errEv == nil && !cancelled) {
				t.Fatalf("job %s (a tag the device refuses): %+v", r.j.Tag, r.evs)
			}
		case errEv != nil:
			failed++
			if faultsDone == 0 {
				t.Fatalf("job %s failed without a fault", r.j.Tag)
			}
		case cancelled:
			// complete or cut short: both fine
		default:
			if len(toks) != len(want) {
				t.Fatalf("job %s: %d events, want %d (neither cancelled nor hit by a fault)", r.j.Tag, len(toks), len(want))
			}
		}
	}

	alloc, seqs := v.settle()
	_ = alloc
	if seqs != 0 {
		t.Fatalf("%d sequences left open", seqs)
	}
	if n := v.flush(); n != 0 {
		t.Fatalf("flush: %d blocks held", n)
	}
	if a, s, _, _ := v.dev.snapshot(); a != 0 || s != 0 {
		t.Fatalf("after the flush: %d blocks, %d sequences", a, s)
	}
	if v.obs.qdepth.Load() != 0 || v.obs.kv.Load() != 0 {
		t.Fatalf("queue depth %d, kv blocks used %d", v.obs.qdepth.Load(), v.obs.kv.Load())
	}
	t.Logf("seed %d: %d jobs, %d failed by a fault, %d Resets, %d Steps", seed, n, failed, v.dev.resetCount(), v.dev.countOf("Step"))
}

// The invariant checker itself: a consistent state passes, and each kind of corruption is found.
func TestInvariantCheckerFindsCorruption(t *testing.T) {
	build := func() *Engine {
		v := newEnv(t)
		e := New(v.dev, v.cfg)
		e.kvTotal = 10
		e.deviceFree = 5 // 10 blocks = 5 free + reserve 2 + free list 1 + the job's 2
		e.reserve = []uint32{0, 1}
		e.freeList = []uint32{2}
		r := &req{id: 1, need: 2, seq: 7, blocks: []uint32{3, 4}, stepped: true, events: make(chan shared.Event, 1), job: &shared.Job{}}
		q := &req{id: 2, need: 1, queued: true, events: make(chan shared.Event, 1), job: &shared.Job{}}
		e.batch = []*req{r}
		e.queue = []*req{q}
		e.byID[1], e.byID[2] = r, q
		e.queueDepth = 1 // the queued job; the job in the batch has been in a Step
		return e
	}
	if err := build().invariantError(); err != nil {
		t.Fatalf("consistent state: %v", err)
	}
	cases := map[string]func(e *Engine){
		"a block twice":                  func(e *Engine) { e.reserve = append(e.reserve, 3) },
		"free list overlaps the reserve": func(e *Engine) { e.freeList = append(e.freeList, 1) },
		"pool does not add up":           func(e *Engine) { e.deviceFree++ },
		"job without a sequence":         func(e *Engine) { e.batch[0].seq = 0 },
		"wrong number of blocks":         func(e *Engine) { e.batch[0].blocks = e.batch[0].blocks[:1]; e.deviceFree++ },
		"queue depth":                    func(e *Engine) { e.queueDepth = 2 },
		"queued job not marked":          func(e *Engine) { e.queue[0].queued = false },
		"cancelled job in the queue":     func(e *Engine) { e.queue[0].cancelled.Store(true) },
		"byID has a stranger":            func(e *Engine) { e.byID[9] = &req{id: 9} },
		"batch job missing from byID":    func(e *Engine) { delete(e.byID, 1) },
		"job in queue and batch":         func(e *Engine) { e.queue = append(e.queue, e.batch[0]); e.queueDepth++ },
	}
	for name, corrupt := range cases {
		e := build()
		corrupt(e)
		if err := e.invariantError(); err == nil {
			t.Errorf("%s: not found", name)
		}
	}
}
