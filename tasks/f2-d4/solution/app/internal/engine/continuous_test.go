// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"f2ref/internal/shared"
)

type preemptionObserver struct {
	*obsRec
	count atomic.Int64
}

func (o *preemptionObserver) Preempted() { o.count.Add(1) }

func TestContinuousRecomputation(t *testing.T) {
	v := newEnv(t)
	v.cfg.Continuous = true
	v.cfg.IdlePoll = time.Hour
	v.cfg.PrefillChunk = 6
	v.dev.blockTokens, v.dev.poolBlocks = 4, 12
	obs := &preemptionObserver{obsRec: v.obs}
	v.cfg.Obs = obs
	v.start()
	jobs := []*shared.Job{v.seeded("first", 8, 30, 1), v.seeded("second", 8, 30, 2), v.seeded("third", 8, 30, 3)}
	handles := v.submitTogether(jobs...)
	for i, h := range handles {
		v.checkEvents(jobs[i], v.collect(h))
	}
	if n := v.flush(); n != 0 {
		t.Fatalf("idle blocks = %d", n)
	}
	v.dev.mu.Lock()
	defer v.dev.mu.Unlock()
	opens := 0
	for _, c := range v.dev.calls {
		opens += len(c.specs)
	}
	if got := int(obs.count.Load()); got == 0 || got != opens-len(jobs) {
		t.Fatalf("%d completed recomputations with %d sequence opens for %d admissions", got, opens, len(jobs))
	}
	for _, j := range jobs {
		if n := v.dev.produced[j.Tag]; n != j.MaxTokens {
			t.Fatalf("%s sampled %d tokens, want %d", j.Tag, n, j.MaxTokens)
		}
	}
	if len(v.dev.seqs) != 0 || len(v.dev.allocated) != 0 {
		t.Fatal("idle sequences or blocks were retained")
	}
}

func TestContinuousLateAdmission(t *testing.T) {
	v := newEnv(t)
	v.cfg.Continuous = true
	entered, release := make(chan struct{}), make(chan struct{})
	v.dev.before = func(ctx context.Context, op string, n int) {
		if op == "Step" && n == 2 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}
	v.start()
	long := v.job("long", 8, 32)
	h := v.submit(long)
	<-entered
	short := v.job("late", 8, 1)
	h2 := v.submit(short)
	close(release)
	shortEvents := v.collect(h2)
	longEvents := v.collect(h)
	v.checkEvents(short, shortEvents)
	v.checkEvents(long, longEvents)
	if !shortEvents[0].At.Before(longEvents[len(longEvents)-1].At) {
		t.Fatal("late admission waited until the running request finished")
	}
}
