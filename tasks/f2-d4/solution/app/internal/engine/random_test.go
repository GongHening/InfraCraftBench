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

	pb "f2ref/internal/pb"
	"f2ref/internal/prefix"
	"f2ref/internal/shared"
)

// Random traffic against a fake device that is much too small for it, with cancels at random moments, calls that the device refuses,
// lost replies and device faults. The engine checks its own invariants at the start of every round (a violation panics); the test
// checks what clients see: a job that was not cancelled gets exactly the output of the flat reference, whatever happened to the
// device, a cancelled job gets a correct beginning of it, and in the end nothing but the prefix cache is left on the device. Many
// prompts begin alike, and some jobs come with tokens that they got from another replica.
func TestRandomTraffic(t *testing.T) {
	for seed := int64(1); seed <= 6; seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) { randomTraffic(t, seed) })
	}
}

func randomTraffic(t *testing.T, seed int64) {
	rng := rand.New(rand.NewSource(seed))
	v := newEnv(t)
	v.dev.poolBlocks = 64 // 1024 tokens: jobs wait for blocks and push each other out
	v.dev.eosEvery = 40
	v.cfg.IdlePoll = 10 * time.Millisecond
	v.cfg.PrefillChunk = 256
	for _, op := range []string{"AllocBlocks", "OpenSeq"} { // the device refuses some calls because its queue is full
		v.dev.failOn[op] = map[int]error{}
		for i := 1; i <= 400; i++ {
			if rng.Intn(10) == 0 {
				v.dev.failOn[op][i] = appError(op, pb.Code_LIMIT_EXCEEDED, pb.Reason_REASON_QUEUE_FULL, -1, "")
			}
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
	trunk := v.job("trunk", 300, 1)
	branch := v.following(trunk, 150, "branch", 150, 1)
	for i := range recs {
		prompt := 4 + rng.Intn(400)
		maxTok := 1 + rng.Intn(50)
		j := v.seeded(fmt.Sprintf("r-%d-%d", seed, i), prompt, maxTok, rng.Uint64())
		if begin := []*shared.Job{nil, trunk, branch}[rng.Intn(3)]; begin != nil {
			j.Prompt = v.following(begin, 1+rng.Intn(300), j.Tag, rng.Intn(100), 1).Prompt
		}
		if rng.Intn(4) == 0 {
			j.Sampling = shared.Sampling{} // greedy
		}
		j.Stops = stopSets[rng.Intn(len(stopSets))]
		if evs := v.expected(j); rng.Intn(5) == 0 {
			j.Known = tokensOf(evs[:rng.Intn(len(evs))])
		}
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
	}
	wg.Wait()
	close(stopFlush)
	fwg.Wait()
	if t.Failed() {
		return
	}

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
			t.Fatalf("job %s failed after %d events", r.j.Tag, len(toks))
		case cancelled:
			// complete or cut short: both fine
		default:
			if len(toks) != len(want) {
				t.Fatalf("job %s: %d events, want %d", r.j.Tag, len(toks), len(want))
			}
		}
	}

	v.checkEmpty()
	t.Logf("seed %d: %d jobs, %d Resets, %d Steps, %d preemptions, %d tokens from the cache", seed, n, v.dev.resetCount(), v.dev.countOf("Step"),
		v.obs.preempted.Load(), v.obs.hits.Load())
}

// The invariant checker itself: a consistent state passes, and each kind of corruption is found.
func TestInvariantCheckerFindsCorruption(t *testing.T) {
	build := func() *Engine {
		v := newEnv(t)
		e := New(v.dev, v.cfg)
		e.blockTokens, e.kvTotal = 16, 10
		e.deviceFree = 5 // 10 blocks = 5 free + 2 in the reserve + the 3 of the jobs, which share one
		e.reserve = []uint32{0, 1}
		keys := prefix.Keys("m", promptFor("p", 20), 16)
		b := e.cache.Publish(nil, keys[0], 3)
		r1 := &req{id: 1, need: 3, keys: keys, stepped: true,
			place: place{seq: 7, blocks: []uint32{3, 4}, shared: []*prefix.Block{b}, tableLen: 2, written: 20}}
		r2 := &req{id: 2, need: 3, keys: keys, stepped: true,
			place: place{seq: 8, blocks: []uint32{3, 5}, shared: []*prefix.Block{e.cache.Take(keys[0])}, tableLen: 2, written: 20}}
		q := &req{id: 3, need: 1, queued: true}
		e.batch, e.queue = []*req{r1, r2}, []*req{q}
		e.byID[1], e.byID[2], e.byID[3] = r1, r2, q
		e.claim(r1)
		e.claim(r2)
		e.queueDepth = 1 // the queued job; those of the batch have been in a Step
		return e
	}
	if err := build().invariantError(); err != nil {
		t.Fatalf("consistent state: %v", err)
	}
	cases := []struct {
		want    string
		corrupt func(e *Engine)
	}{
		{"block 3 is held twice", func(e *Engine) { e.reserve = append(e.reserve, 3) }},
		{"block 4 is held twice", func(e *Engine) { e.batch[1].blocks[1] = 4 }},
		{"has block 6 in its table where it shares block 3", func(e *Engine) { e.batch[1].blocks[0] = 6 }},
		{"without a sequence", func(e *Engine) { e.batch[0].seq = 0 }},
		{"20 tokens in 1 blocks", func(e *Engine) { e.batch[0].blocks = e.batch[0].blocks[:1] }},
		{"its table covers 16", func(e *Engine) { e.batch[0].tableLen = 1 }},
		{"it needs at most 1", func(e *Engine) { e.batch[0].need = 1 }},
		{"stands behind job 2 in the batch", func(e *Engine) { e.batch = append(e.batch, &req{id: 0, place: place{seq: 9}}) }},
		{"the claims on 1 prompt blocks", func(e *Engine) { e.unclaim(e.batch[0]) }},
		{"the pool has 10 blocks", func(e *Engine) { e.deviceFree++ }},
		{"1 sequences are not closed", func(e *Engine) { e.closeList = []uint64{9} }},
		{"1 jobs that ended are not released", func(e *Engine) { e.ended = []*req{{id: 9}} }},
		{"not marked queued", func(e *Engine) { e.queue[0].queued = false }},
		{"in the queue and cancelled", func(e *Engine) { e.queue[0].cancelled.Store(true) }},
		{"in the queue and in the batch", func(e *Engine) { e.queue[0].id = 1 }},
		{"stands behind job 3 in the queue", func(e *Engine) { e.queue = append(e.queue, &req{id: 0, queued: true}) }},
		{"has a place on the device", func(e *Engine) { e.queue[0].seq = 9 }},
		{"queue depth 2", func(e *Engine) { e.queueDepth = 2 }},
		{"byID has 4 jobs", func(e *Engine) { e.byID[9] = &req{id: 9} }},
		{"job 9 is known", func(e *Engine) { delete(e.byID, 1); e.byID[9] = &req{id: 9} }},
	}
	for _, c := range cases {
		e := build()
		c.corrupt(e)
		if err := e.invariantError(); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("want an error with %q, got %v", c.want, err)
		}
	}
}
