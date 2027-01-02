// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"context"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"f2ref/internal/shared"
)

// first returns the first Step entry of a job.
func (v *env) first(tag string) entry {
	v.t.Helper()
	for _, en := range v.dev.entries() {
		if en.tag == tag {
			return en
		}
	}
	v.t.Fatalf("no Step has included %s", tag)
	return entry{}
}

// A job takes the full blocks that its prompt has in common with an earlier one and writes the rest, the block with its last prompt
// token always: only that entry can sample its first token.
func TestALaterJobTakesACommonBeginningFromTheCache(t *testing.T) {
	v := newEnv(t)
	v.start()
	base := v.job("base", 96, 20)
	v.checkEvents(base, v.collect(v.submit(base)))
	if n := v.checkRest(); n != 5 {
		t.Fatalf("%d blocks are cached after a prompt of 96 tokens, want 5", n)
	}
	table, hits := v.first("base").table, 0
	for _, c := range []struct{ common, more, taken int }{
		{96, 0, 80}, // the same prompt
		{50, 0, 48},
		{90, 30, 80},
		{10, 90, 0},
		{96, 40, 80},
	} {
		tag := fmt.Sprintf("%d+%d", c.common, c.more)
		j := v.following(base, c.common, tag, c.more, 20)
		v.checkEvents(j, v.collect(v.submit(j)))
		en := v.first(tag)
		if want := (entry{en.step, tag, flagPrefill, c.taken, c.common + c.more - c.taken, en.table}); fmt.Sprint(en) != fmt.Sprint(want) {
			t.Errorf("%s: the first entry is %+v, want %+v", tag, en, want)
		}
		if n := c.taken / 16; !slices.Equal(en.table[:n], table[:n]) {
			t.Errorf("%s: the table begins with %v, want the blocks %v", tag, en.table[:n], table[:n])
		}
		if hits += c.taken; v.obs.hits.Load() != int64(hits) {
			t.Errorf("%s: %d tokens are counted as taken from the cache, want %d", tag, v.obs.hits.Load(), hits)
		}
	}
	v.checkEmpty()
}

// Jobs that arrive together with a common beginning: one of them writes it, chunk by chunk, and the others wait for its blocks.
func TestJobsThatComeTogetherWriteACommonBeginningOnce(t *testing.T) {
	v := newEnv(t)
	v.cfg.PrefillChunk = 128
	v.start()
	base := v.job("base", 512, 1)
	var js []*shared.Job
	own := 0
	for i := 1; i <= 5; i++ {
		js = append(js, v.following(base, 512, fmt.Sprintf("j-%d", i), 16*i-8, 10))
		own += 16*i - 8
	}
	for i, h := range v.submitTogether(js...) {
		v.checkEvents(js[i], v.collect(h))
	}
	if n := v.dev.prefilled(); n != 512+own {
		t.Errorf("%d prompt tokens were written, want 512 once and %d of the jobs' own", n, own)
	}
	for _, j := range js[1:] {
		if en := v.first(j.Tag); en.step != 5 && en.step != 6 || en.pos != 512 {
			t.Errorf("the first entry of %s is %+v, want position 512 as soon as four Steps have written what is before it", j.Tag, en)
		}
	}
	if n := v.obs.hits.Load(); n != 4*512 {
		t.Errorf("%d tokens are counted as taken from the cache, want %d", n, 4*512)
	}
	v.checkEmpty()
}

// The client whose job writes the common beginning leaves: the next job goes on where it stopped.
func TestTheNextJobGoesOnWhenTheWriterLeaves(t *testing.T) {
	v := newEnv(t)
	v.cfg.PrefillChunk = 128
	release := gateStep(v, 3)
	defer release()
	v.start()
	writer := v.job("writer", 1030, 50)
	js := []*shared.Job{writer, v.following(writer, 1024, "next", 20, 10), v.following(writer, 1024, "last", 30, 10)}
	hs := v.submitTogether(js...)
	v.waitFor("the third chunk", func() bool { return v.dev.countOf("Step") == 3 })
	v.eng.Cancel(hs[0])
	release()
	if evs := v.collect(hs[0]); len(evs) != 0 {
		t.Fatalf("the job that was cancelled got %+v", evs)
	}
	v.checkEvents(js[1], v.collect(hs[1]))
	v.checkEvents(js[2], v.collect(hs[2]))
	if en := v.first("next"); en.step != 4 || en.pos != 3*128 {
		t.Errorf("the next job begins with %+v, want position %d in the fourth Step", en, 3*128)
	}
	if n := v.dev.prefilled(); n != 1024+20+30 {
		t.Errorf("%d prompt tokens were written, want 1024 once and the 50 of the two jobs that stayed", n)
	}
	v.checkEmpty()
}

// Several clients, including the writer, disconnect during prefill of a long
// shared beginning. The survivors need only one copy and their own suffixes.
func TestColdPrefixSurvivesConcurrentDisconnects(t *testing.T) {
	v := newEnv(t)
	v.cfg.PrefillChunk = 256
	release := gateStep(v, 4)
	defer release()
	v.start()
	const common = 6144
	base := v.job("base", common, 1)
	var js []*shared.Job
	for i := 0; i < 24; i++ {
		js = append(js, v.following(base, common, fmt.Sprintf("follower-%d", i), 67+i, 32))
	}
	hs := v.submitTogether(js...)
	v.waitFor("the fourth shared chunk", func() bool { return v.dev.countOf("Step") == 4 })
	want := common
	for i, h := range hs {
		if i%3 == 0 {
			v.eng.Cancel(h)
		} else {
			want += len(js[i].Prompt) - common
		}
	}
	release()
	for i, h := range hs {
		evs := v.collect(h)
		if i%3 == 0 {
			if len(evs) != 0 {
				t.Errorf("cancelled client %d received %d events", i, len(evs))
			}
			continue
		}
		v.checkEvents(js[i], evs)
	}
	if got := v.dev.prefilled(); got > want {
		t.Fatalf("shared prompt written repeatedly: %d tokens, want at most %d", got, want)
	}
	v.checkEmpty()
}

// A device failure while a common beginning is written, and one while it is in use: the cache is void, and the beginning is written once
// more.
func TestACommonBeginningIsWrittenOnceMoreAfterADeviceError(t *testing.T) {
	for _, step := range []int{3, 9} {
		t.Run(fmt.Sprintf("step%d", step), func(t *testing.T) {
			v := newEnv(t)
			v.cfg.PrefillChunk = 128
			v.dev.injectFault("Step", step)
			v.start()
			base := v.job("base", 512, 1)
			js := []*shared.Job{v.following(base, 512, "a", 10, 20), v.following(base, 512, "b", 20, 20), v.following(base, 512, "c", 30, 20)}
			for i, h := range v.submitTogether(js...) {
				v.checkEvents(js[i], v.collect(h))
			}
			before, after := 0, 0 // what was written at the positions of the beginning
			for _, en := range v.dev.entries() {
				if en.pos < 512 && en.step < step {
					before += en.n
				} else if en.pos < 512 {
					after += en.n
				}
			}
			if before != min(128*(step-1), 512) || after != 512 {
				t.Errorf("%d tokens of the beginning were written before the failure and %d after it", before, after)
			}
			v.checkEmpty()
		})
	}
}

// A flush while jobs use a common beginning: they go on, later jobs do not find it, and its blocks come back with the last user.
func TestFlushWhileJobsShareABeginning(t *testing.T) {
	v := newEnv(t)
	release := gateStep(v, 3)
	defer release()
	v.start()
	a := v.job("a", 260, 20)
	b := v.following(a, 256, "b", 14, 30)
	hs := v.submitTogether(a, b)
	v.waitFor("the Step that blocks", func() bool { return v.dev.countOf("Step") == 3 })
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
	if n := <-held; n != 16+1+1 {
		t.Fatalf("the flush says %d blocks are held, want the 16 that both jobs use and one more for each", n)
	}
	if n := v.eng.CacheBlocks(); n != 0 {
		t.Fatalf("%d blocks are in the cache after the flush", n)
	}
	c := v.following(a, 256, "c", 10, 5)
	hc := v.submit(c)
	v.checkEvents(a, v.collect(hs[0]))
	v.checkEvents(b, v.collect(hs[1]))
	v.checkEvents(c, v.collect(hc))
	if en := v.first("c"); en.pos != 0 || en.n != 266 {
		t.Errorf("the job that came after the flush begins with %+v, want its whole prompt", en)
	}
	if n := v.checkRest(); n != 16 {
		t.Errorf("%d blocks are cached at the end, want the 16 of the last job", n)
	}
	v.checkEmpty()
}

// The cache takes no memory from the jobs: it gives up as many blocks as they need, and what is left of a beginning is still of use.
func TestTheCacheGivesWay(t *testing.T) {
	v := newEnv(t)
	v.dev.poolBlocks = 40
	v.start()
	small, large := v.job("small", 320, 1), v.job("large", 480, 17) // 20 blocks, 19 of them cached afterwards; 31 blocks
	for _, j := range []*shared.Job{small, large} {
		v.checkEvents(j, v.collect(v.submit(j)))
	}
	if n := v.checkRest(); n != 9+29 {
		t.Errorf("%d blocks are cached, want the first 9 of the small prompt and the 29 of the large one", n)
	}
	again := v.following(small, 320, "again", 0, 5)
	v.checkEvents(again, v.collect(v.submit(again)))
	if en := v.first("again"); en.pos != 9*16 {
		t.Errorf("the small prompt begins with %+v when it comes again, want position %d", en, 9*16)
	}
	if n := v.obs.preempted.Load(); n != 0 {
		t.Errorf("%d preemptions", n)
	}
	v.checkEmpty()
}

// Three jobs that fit side by side only because they have most of their prompts in common.
func TestACommonBeginningCountsOnce(t *testing.T) {
	v := newEnv(t)
	v.dev.poolBlocks = 80
	v.start()
	a := v.job("a", 1030, 10) // 65 blocks
	js := []*shared.Job{a, v.following(a, 1000, "b", 30, 10), v.following(a, 1000, "c", 30, 10)}
	for i, h := range v.submitTogether(js...) {
		v.checkEvents(js[i], v.collect(h))
	}
	v.checkOpenings([]string{"a", "b", "c"})
	if n := v.obs.preempted.Load(); n != 0 {
		t.Errorf("%d preemptions", n)
	}
	v.checkEmpty()
}

// A job that had to make room finds the beginning of its prompt in the cache when it gets its next place, and writes the rest.
func TestAPreemptedJobFindsItsPromptAgain(t *testing.T) {
	v := newEnv(t)
	v.dev.poolBlocks = 17
	v.start()
	js := []*shared.Job{v.job("short", 80, 30), v.job("long", 160, 40)}
	for i, h := range v.submitTogether(js...) {
		v.checkEvents(js[i], v.collect(h))
	}
	v.checkOpenings([]string{"short", "long"}, []string{"long"})
	var again entry
	for _, en := range v.dev.entries() {
		if en.tag == "long" && en.flags&flagPrefill != 0 {
			again = en
		}
	}
	if again.pos != 9*16 || again.n != 160+16-9*16 || again.flags != flagPrefill|flagNoSample {
		t.Errorf("with its next place the job writes %+v, want what follows the 9 blocks in the cache", again)
	}
	if p, h := v.obs.preempted.Load(), v.obs.hits.Load(); p != 1 || h != 9*16 {
		t.Errorf("%d preemptions and %d tokens from the cache are counted, want 1 and %d", p, h, 9*16)
	}
	v.checkEmpty()
}

// A job that comes from another replica brings its tokens along: the device writes them and samples only what follows, and the text
// stream goes on in the middle of a character or of a stop string.
func TestAJobGoesOnAfterItsKnownTokens(t *testing.T) {
	toks := []uint32{16 + 'a', 16 + 0xE4, 16 + 0xB8, 16 + 0xAD, 16 + 'x', 16 + 'c', 16 + 'd', 16 + 'e'}
	for n := range 7 {
		t.Run(fmt.Sprintf("known%d", n), func(t *testing.T) {
			v := newEnv(t)
			j := v.job("text", 30, 20)
			j.Stops, j.Known = []string{"cd"}, toks[:n]
			v.dev.setForced("text", toks...)
			v.dev.firstPos["text"] = len(j.Prompt) - 1 // the device samples the rest of them
			v.start()
			evs := v.collect(v.submit(j))
			v.checkEvents(j, evs)
			if len(evs) != 7-n || v.dev.producedFor("text") != 7-n {
				t.Fatalf("%d events and %d sampled tokens, want %d", len(evs), v.dev.producedFor("text"), 7-n)
			}
			if depth := v.obs.qmax.Load(); n > 0 && depth != 0 {
				t.Errorf("the queue depth was %d: a Step has included this job already", depth)
			}
			v.checkEmpty()
		})
	}
}

func TestKnownTokensAreWrittenInChunks(t *testing.T) {
	v := newEnv(t)
	v.cfg.PrefillChunk = 128
	v.dev.injectFault("Step", 2)
	v.start()
	j := v.seeded("moved", 100, 500, 7)
	j.Known = refTokens(j.Prompt, 7, 1, 400, 0, v.dev.eos, nil)
	evs := v.collect(v.submit(j))
	v.checkEvents(j, evs)
	if n := v.dev.producedFor("moved"); len(evs) != 100 || n != 100 {
		t.Fatalf("%d events and %d sampled tokens, want 100", len(evs), n)
	}
	if n := v.obs.preempted.Load(); n != 0 {
		t.Errorf("%d preemptions are counted for a job that has moved", n)
	}
	v.checkEmpty()
}

// The engine knows how much slower than its latency model the device runs.
func TestSlowdown(t *testing.T) {
	v := newEnv(t)
	v.start()
	if f := v.eng.Slowdown(); f != 0 {
		t.Fatalf("the slowdown is %v before the first Step", f)
	}
	for i, slow := range []float64{1, 4, 1} {
		v.dev.setSlow(slow)
		j := v.job(fmt.Sprintf("j-%d", i), 700, 1+i) // the last Step is a PREFILL first, then a decode
		v.checkEvents(j, v.collect(v.submit(j)))
		if f := v.eng.Slowdown(); math.Abs(f-slow) > 1e-6 {
			t.Errorf("the slowdown is %v, want %v", f, slow)
		}
	}
	v.dev.FaultNow()
	v.waitFor("the recovery", func() bool { return v.dev.resetCount() == 2 && v.eng.Loaded() })
	if f := v.eng.Slowdown(); f != 0 {
		t.Errorf("the slowdown is %v after the recovery", f)
	}
}

func TestSpan(t *testing.T) {
	for _, c := range []struct {
		a, b, join span
		meets      bool
	}{
		{span{}, span{}, span{}, false},
		{span{}, span{3, 5}, span{3, 5}, false},
		{span{3, 5}, span{}, span{3, 5}, false},
		{span{3, 5}, span{5, 9}, span{3, 9}, false},
		{span{0, 4}, span{3, 5}, span{0, 5}, true},
		{span{2, 9}, span{3, 5}, span{2, 9}, true},
	} {
		if got := c.a.join(c.b); got != c.join {
			t.Errorf("%v joined with %v is %v, want %v", c.a, c.b, got, c.join)
		}
		if c.a.meets(c.b) != c.meets || c.b.meets(c.a) != c.meets {
			t.Errorf("%v meets %v: want %v", c.a, c.b, c.meets)
		}
	}
}
