// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"sync"
	"sync/atomic"
	"testing"

	"f2ref/internal/shared"
)

func TestAdmitLimit(t *testing.T) {
	a := newAdmit(3)
	for i := 0; i < 3; i++ {
		if !a.tryAcquire() {
			t.Fatalf("acquire %d refused below the limit", i)
		}
	}
	if a.tryAcquire() || a.inFlight() != 3 {
		t.Fatalf("acquired beyond the limit: in flight %d", a.inFlight())
	}
	a.release()
	if a.inFlight() != 2 || !a.tryAcquire() || a.tryAcquire() {
		t.Fatalf("after a release: in flight %d", a.inFlight())
	}
	for i := 0; i < 3; i++ {
		a.release()
	}
	if a.inFlight() != 0 {
		t.Fatalf("in flight %d", a.inFlight())
	}
}

// Many goroutines, a small limit: the count never exceeds the limit and returns to 0.
func TestAdmitConcurrent(t *testing.T) {
	const limit = 7
	a := newAdmit(limit)
	var over, granted atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 5000; i++ {
				if a.tryAcquire() {
					granted.Add(1)
					if a.inFlight() > limit {
						over.Add(1)
					}
					a.release()
				}
			}
		}()
	}
	wg.Wait()
	if over.Load() != 0 {
		t.Errorf("the count exceeded the limit %d times", over.Load())
	}
	if granted.Load() == 0 || a.inFlight() != 0 {
		t.Errorf("granted %d, in flight %d", granted.Load(), a.inFlight())
	}
}

func TestTally(t *testing.T) {
	var tl tally
	for _, text := range []string{"", "a", "", "", "bc"} {
		tl.add(shared.Event{Text: text})
	}
	if tl.completion != 5 || tl.text.String() != "abc" {
		t.Errorf("completion %d text %q: every token event counts, whatever its text", tl.completion, tl.text.String())
	}
	job := &shared.Job{Prompt: make([]uint32, 17)}
	if p, c, total := tl.usage(job); p != 17 || c != 5 || total != 22 {
		t.Errorf("usage %d %d %d", p, c, total)
	}
	var empty tally
	empty.add(shared.Event{})
	if p, c, total := empty.usage(&shared.Job{Prompt: make([]uint32, 4)}); p != 4 || c != 1 || total != 5 {
		t.Errorf("one empty token event: usage %d %d %d", p, c, total)
	}
}
