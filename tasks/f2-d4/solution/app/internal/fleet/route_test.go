// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package fleet

import (
	"context"
	"testing"
	"time"

	"f2ref/internal/link"
	"f2ref/internal/prefix"
	"f2ref/internal/shared"
)

// Which of three replicas gets a job of 4200 tokens. A case changes what the replicas offer or what they have to do already.
func TestChoose(t *testing.T) {
	const prefixBlocks = 4096 / 16
	for _, c := range []struct {
		name string
		set  func(f *Fleet, offers []*link.Offer)
		fail int // the replica that has just failed the job, from 1; 0: none
		want int
	}{
		{"equal ones take turns", func(f *Fleet, _ []*link.Offer) { f.next = 2 }, 0, 2},
		{"a cached prefix is worth a longer queue", func(f *Fleet, o []*link.Offer) {
			o[1].HitBlocks, f.replicas[1].active, f.replicas[1].contexts = prefixBlocks, 3, 3*4200
		}, 0, 1},
		{"but not any queue", func(f *Fleet, o []*link.Offer) {
			o[1].HitBlocks, f.replicas[1].active, f.replicas[1].contexts = prefixBlocks, 4, 4*4200
		}, 0, 0},
		{"the longer of two cached prefixes", func(_ *Fleet, o []*link.Offer) {
			o[0].HitBlocks, o[2].HitBlocks = prefixBlocks/2, prefixBlocks
		}, 0, 2},
		{"as many jobs with shorter contexts", func(f *Fleet, _ []*link.Offer) {
			for i, r := range f.replicas {
				r.active, r.contexts = 4, 8000-1000*i
			}
		}, 0, 2},
		{"prompts that are still to be written", func(f *Fleet, _ []*link.Offer) {
			f.replicas[0].pending, f.replicas[2].pending = 5000, 3000
		}, 0, 1},
		{"a device that is full", func(f *Fleet, _ []*link.Offer) {
			f.replicas[0].private, f.replicas[1].active, f.replicas[2].active = 1313, 5, 6
		}, 0, 1},
		{"a slow device", func(f *Fleet, o []*link.Offer) {
			o[0].Slowdown, f.replicas[0].trial = 4, time.Now()
			f.replicas[1].active, f.replicas[2].active = 21, 20
		}, 0, 2},
		{"a slow device after a while", func(_ *Fleet, o []*link.Offer) { o[1].Slowdown = 4 }, 0, 1},
		{"a slow device that has a job", func(f *Fleet, o []*link.Offer) {
			o[0].Slowdown, f.replicas[0].active = 4, 1
			f.replicas[1].active, f.replicas[2].active = 20, 21
		}, 0, 1},
		{"a device in recovery", func(f *Fleet, o []*link.Offer) {
			o[0].Loaded = false
			o[1].Slowdown, f.replicas[1].active = 4, 20
			o[2].Slowdown, f.replicas[2].active = 4, 21
		}, 0, 1},
		{"the one that has failed the job", func(_ *Fleet, o []*link.Offer) { o[1].Loaded, o[2].Loaded = false, false }, 1, 1},
		{"one that leaves", func(_ *Fleet, o []*link.Offer) { o[1].Leaving, o[2].Leaving = true, true }, 1, 0},
		{"one that has not answered or has no model", func(_ *Fleet, o []*link.Offer) { o[0], o[1].Started = nil, false }, 3, 2},
		{"none", func(_ *Fleet, o []*link.Offer) { o[0], o[1].Started, o[2].Started = nil, false, false }, 0, -1},
	} {
		t.Run(c.name, func(t *testing.T) {
			f, err := New(Config{Workers: []Worker{{Node: "n1"}, {Node: "n2"}, {Node: "n3"}}})
			if err != nil {
				t.Fatal(err)
			}
			f.width = 16
			var offers []*link.Offer
			for range f.replicas {
				offers = append(offers, &link.Offer{State: link.State{Started: true, Loaded: true, KVTokens: 21504, Slowdown: 1}})
			}
			c.set(f, offers)
			var avoid *replica
			if c.fail > 0 {
				avoid = f.replicas[c.fail-1]
			}
			j := &job{spec: shared.Job{Prompt: make([]uint32, 4000), Known: make([]uint32, 200), MaxTokens: 256}, ctx: context.Background()}
			p := f.choose(j, avoid, offers)
			if c.want < 0 {
				if p != nil {
					t.Fatalf("the job goes to %s, want none", p.Node)
				}
				return
			}
			if p == nil || p.replica != f.replicas[c.want] || j.at != p {
				t.Fatalf("the job goes to %+v, want %s", p, f.replicas[c.want].Node)
			}
			active, contexts, pending, blocks := p.active, p.contexts, p.pending, p.blocks()
			f.leave(j, p)
			miss := 4200 - 16*offers[c.want].HitBlocks
			if p.active != active-1 || p.contexts != contexts-4200 || p.pending != pending-miss || p.blocks() != blocks-264 || j.at != nil {
				t.Errorf("the job counts for %d jobs, %d tokens of context, %d to write and %d KV blocks, want 1, 4200, %d and 264",
					active-p.active, contexts-p.contexts, pending-p.pending, blocks-p.blocks(), miss)
			}
		})
	}
}

func routingFleet(t *testing.T, capacity int) (*Fleet, []*link.Offer) {
	t.Helper()
	f, err := New(Config{Workers: []Worker{{Node: "a"}, {Node: "b"}, {Node: "c"}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.stop)
	f.width = 16
	offers := make([]*link.Offer, len(f.replicas))
	for i := range offers {
		offers[i] = &link.Offer{State: link.State{Started: true, Loaded: true, KVTokens: capacity, BlockTokens: f.width}}
	}
	return f, offers
}

func routeJob(prompt, limit int, first uint32) *job {
	spec := newJob("route", prompt, limit)
	spec.Prompt[0] = first
	return &job{spec: *spec, ctx: context.Background(), keys: prefix.Keys("", spec.Prompt, 16)}
}

// Two streams leave one device. The second replacement fits there even
// before the first one has produced a token. The workers in decode look
// cheaper, but three unrelated 7248-token prompts cannot run together.
func TestRouteUsesSpaceBeforePrefillCost(t *testing.T) {
	for _, hits := range []int{0, 452} {
		f, offers := routingFleet(t, 21504)
		var streams []*job
		for i := range 6 {
			j := routeJob(7248, 896, uint32(i+1))
			p := f.choose(j, nil, offers)
			if p == nil {
				t.Fatal("no initial placement")
			}
			f.received(j, p, link.Line{Index: 1})
			streams = append(streams, j)
		}
		for _, r := range f.replicas {
			if r.active != 2 {
				t.Fatalf("%s has %d streams before cancellation", r.Node, r.active)
			}
		}
		c := f.replicas[2]
		for _, j := range streams {
			if j.at.replica == c {
				f.leave(j, j.at)
			}
		}
		if c.blocks() != 0 {
			t.Fatalf("cancelled streams left %d blocks", c.blocks())
		}
		// A cache hit with no live users still needs the blocks in the batch.
		offers[0].HitBlocks, offers[1].HitBlocks = hits, hits
		for i := range 2 {
			j := routeJob(7248, 896, uint32(i+7))
			if p := f.choose(j, nil, offers); p == nil || p.replica != c {
				t.Fatalf("replacement %d with %d cache hits went to %+v, want c", i+1, hits, p)
			}
		}
		if c.blocks() != 2*454 || c.pending != 2*7248 {
			t.Fatalf("two cold prompts count for %d blocks and %d pending tokens", c.blocks(), c.pending)
		}
	}
}

// The shared blocks can still be cold, or the job that first requested
// them can be gone. As long as a user remains, each block counts once.
func TestRouteSharesColdClaimsUntilFlush(t *testing.T) {
	f, offers := routingFleet(t, 128)
	a := f.replicas[0]
	first := routeJob(65, 63, 1)
	second := routeJob(65, 63, 1)
	second.spec.Prompt[64] = 2 // distinct private suffix
	f.jobs[1], f.jobs[2] = first, second
	if p := f.choose(first, nil, offers); p == nil || p.replica != a || a.blocks() != 6 {
		t.Fatalf("first placement %+v, blocks %d", p, a.blocks())
	}
	// The other two workers have only five blocks left each.
	f.replicas[1].private, f.replicas[2].private = 3, 3
	if p := f.choose(second, nil, offers); p == nil || p.replica != a || a.blocks() != 8 {
		t.Fatalf("second placement %+v, blocks %d, want a with four shared and four private blocks", p, a.blocks())
	}
	f.leave(first, first.at)
	if a.blocks() != 6 || len(a.claims) != 4 {
		t.Fatalf("survivor has %d blocks, %d shared", a.blocks(), len(a.claims))
	}
	f.flushed(a)
	if a.blocks() != 6 || len(a.claims) != 0 {
		t.Fatalf("flush left %d blocks, %d shareable", a.blocks(), len(a.claims))
	}
	f.leave(second, second.at)
	if a.blocks() != 0 {
		t.Fatalf("leaked %d blocks after flush", a.blocks())
	}
}

// A migrated stream has a 33-token prompt and 47 known tokens. Together
// these occupy five blocks plus one for growth. Another two-block job
// fits until the next token crosses the block boundary.
func TestHandoffCountsHistoryAndGrowthWithoutReservingMaxTokens(t *testing.T) {
	f, offers := routingFleet(t, 128)
	a, b, c := f.replicas[0], f.replicas[1], f.replicas[2]
	offers[2] = nil
	// Give b two small jobs. Both probes would prefer a on cost alone.
	background := []*job{routeJob(8, 1, 3), routeJob(8, 1, 4)}
	for _, other := range background {
		if q := f.choose(other, nil, []*link.Offer{nil, offers[1], nil}); q == nil || q.replica != b {
			t.Fatalf("background placement %+v, want b", q)
		}
	}
	j := routeJob(33, 95, 1)
	j.spec.Known = known(47)
	p := f.choose(j, c, offers)
	if p == nil || p.replica != a || a.blocks() != 6 {
		t.Fatalf("handoff %+v, blocks %d, want a with six blocks", p, a.blocks())
	}
	probe := routeJob(17, 15, 2)
	q := f.choose(probe, nil, offers)
	if q == nil || q.replica != a || a.blocks() != 8 {
		t.Fatalf("two-block job %+v, blocks %d, want a with eight blocks", q, a.blocks())
	}
	f.leave(probe, q)
	f.received(j, p, link.Line{Index: 48})
	if a.blocks() != 7 {
		t.Fatalf("after token 48 got %d blocks, want seven", a.blocks())
	}
	q = f.choose(probe, nil, offers)
	if q == nil || q.replica != b {
		t.Fatalf("after generation grew got %+v, want b", q)
	}
	f.leave(probe, q)
	f.leave(j, p)
	for _, other := range background {
		f.leave(other, other.at)
	}
	if a.blocks() != 0 || b.blocks() != 0 {
		t.Fatalf("after completion a=%d and b=%d blocks", a.blocks(), b.blocks())
	}
}

// A slow device without jobs gets one from time to time, and not a second one right after it.
func TestATrialIsOneJob(t *testing.T) {
	f, err := New(Config{Workers: []Worker{{Node: "n1"}, {Node: "n2"}}})
	if err != nil {
		t.Fatal(err)
	}
	f.width = 16
	offers := []*link.Offer{{State: link.State{Started: true, Loaded: true, KVTokens: 21504, Slowdown: 4}},
		{State: link.State{Started: true, Loaded: true, KVTokens: 21504, Slowdown: 1}}}
	var got []string
	for range 4 {
		j := &job{spec: shared.Job{Prompt: make([]uint32, 100), MaxTokens: 1}, ctx: context.Background()}
		p := f.choose(j, nil, offers)
		got = append(got, p.Node)
		f.leave(j, p)
	}
	if got[0] != "n1" || got[1] != "n2" || got[2] != "n2" || got[3] != "n2" {
		t.Errorf("the jobs go to %v, want the first to n1 and the others to n2", got)
	}
}
