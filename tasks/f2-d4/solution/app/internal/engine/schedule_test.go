// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"testing"

	"f2ref/internal/shared"
)

func (v *env) checkOpenings(want ...[]string) {
	v.t.Helper()
	got := v.dev.openings()
	if len(got) < len(want) || !reflect.DeepEqual(got[:len(want)], want) {
		v.t.Fatalf("OpenSeq calls %v, want %v first", got, want)
	}
}

// A job that arrives while another one runs joins it with the next Step.
func TestLateJobJoinsTheBatch(t *testing.T) {
	v := newEnv(t)
	release := gateStep(v, 2)
	defer release()
	v.start()
	long, late := v.job("long", 40, 32), v.job("late", 40, 3)
	hl := v.submit(long)
	v.waitFor("the second Step", func() bool { return v.dev.countOf("Step") == 2 })
	h := v.submit(late)
	release()
	v.checkEvents(late, v.collect(h))
	v.checkEvents(long, v.collect(hl))
	calls := v.dev.stepCalls()
	for i, want := range [][]string{{"long"}, {"long"}, {"long", "late"}, {"long", "late"}, {"long", "late"}, {"long"}} {
		if !slices.Equal(calls[i].tags, want) {
			t.Fatalf("Step %d has the jobs %v, want %v", i+1, calls[i].tags, want)
		}
	}
}

// Two jobs outgrow the device. The younger one gives its blocks up and later rewrites the lost positions
// without sampling. The next Step decodes the last known token.
func TestYoungestJobMakesRoom(t *testing.T) {
	v := newEnv(t)
	v.dev.poolBlocks = 12
	v.start()
	js := []*shared.Job{v.job("first", 80, 100), v.job("second", 80, 100)} // 5 blocks each, and 12 when they end
	for i, h := range v.submitTogether(js...) {
		v.checkEvents(js[i], v.collect(h))
		if n := v.dev.producedFor(js[i].Tag); n != 100 {
			t.Fatalf("the device sampled %d tokens for %s, want 100", n, js[i].Tag)
		}
	}
	v.checkOpenings([]string{"first", "second"}, []string{"second"})
	calls := v.dev.stepCalls()
	if len(calls) != 100+1+83 {
		t.Fatalf("%d Steps, want 100 for the first job, one recomputation and 83 more samples", len(calls))
	}
	for i, c := range calls {
		want := []string{"second"}
		if i < 17 { // for token 18 both need their seventh block
			want = []string{"first", "second"}
		} else if i < 100 {
			want = []string{"first"}
		}
		if !slices.Equal(c.tags, want) {
			t.Fatalf("Step %d has the jobs %v, want %v", i+1, c.tags, want)
		}
	}
	again := entsOf(calls[100].step)[0]
	again.seq = 0
	if want := (ent{flags: flagPrefill | flagNoSample, pos: 0, n: 80 + 16, keep: 0, nAppend: 6}); again != want {
		t.Fatalf("the first Step of the second place: %+v, want %+v", again, want)
	}
	next := entsOf(calls[101].step)[0]
	next.seq = 0
	if want := (ent{pos: 80 + 16, n: 1, keep: 6, nAppend: 1}); next != want {
		t.Fatalf("the first decode after recomputation: %+v, want %+v", next, want)
	}
	if n := v.obs.preempted.Load(); n != 1 {
		t.Fatalf("%d preemptions are counted, want 1", n)
	}
	v.checkEmpty()
}

func TestShortRecomputationAtFullCapacity(t *testing.T) {
	v := newEnv(t)
	v.cfg.PrefillChunk = 256
	v.start()
	js := []*shared.Job{v.job("a", 7056, 256), v.job("b", 7056, 256), v.job("c", 7056, 256), v.job("short", 80, 240)}
	for i, h := range v.submitTogether(js...) {
		v.checkEvents(js[i], v.collect(h))
	}
	var previous uint64
	samples, resumes := 0, 0
	for _, call := range v.dev.stepCalls() {
		index := slices.Index(call.tags, "short")
		if index < 0 {
			continue
		}
		en := entsOf(call.step)[index]
		if previous != 0 && previous != en.seq {
			resumes++
			if samples == 0 || 80+samples > v.cfg.PrefillChunk || en.flags != flagPrefill|flagNoSample {
				t.Fatalf("unexpected first entry on resume after %d samples: %+v", samples, en)
			}
		}
		previous = en.seq
		if en.flags&flagNoSample == 0 {
			samples++
		}
	}
	if resumes == 0 || samples != js[3].MaxTokens {
		t.Fatalf("short job resumed %d times and sampled %d tokens", resumes, samples)
	}
	v.checkEmpty()
}

// A job that does not fit waits; a later one that needs little memory does not wait with it.
func TestSmallJobPassesALargeOneThatWaits(t *testing.T) {
	v := newEnv(t)
	v.dev.poolBlocks = 100
	v.start()
	js := []*shared.Job{v.job("large-1", 800, 200), v.job("large-2", 800, 10), v.job("small", 30, 5)}
	for i, h := range v.submitTogether(js...) {
		v.checkEvents(js[i], v.collect(h))
	}
	v.checkOpenings([]string{"large-1", "small"}, []string{"large-2"})
	v.checkEmpty()
}

// The jobs that pass a waiting one leave it its room: it is served as soon as the older one has ended, although small jobs that would
// fit are in the queue all the time.
func TestAWaitingJobKeepsItsRoom(t *testing.T) {
	v := newEnv(t)
	v.dev.poolBlocks = 100
	v.start()
	js := []*shared.Job{v.job("runs", 400, 60), v.job("waits", 1270, 10)} // 26 blocks and 80
	var small []string
	for i := 0; i < 30; i++ {
		small = append(small, fmt.Sprintf("s-%d", i))
		js = append(js, v.job(small[i], 30, 40)) // 3 blocks at first: beside the 80 there is room for six of them
	}
	for i, h := range v.submitTogether(js...) {
		v.checkEvents(js[i], v.collect(h))
	}
	v.checkOpenings(append([]string{"runs"}, small[:6]...), small[6:12], []string{"waits"})
	v.checkEmpty()
}

// At full device size two large requests leave space for short streams even
// when the oldest queued request needs another 8k context.
func TestShortStreamsRunDuringLongPrefill(t *testing.T) {
	v := newEnv(t)
	v.cfg.PrefillChunk = 256
	v.start()
	var js []*shared.Job
	for i := 0; i < 4; i++ {
		js = append(js, v.job(fmt.Sprintf("long-%d", i), 8000, 128))
	}
	for i := 0; i < 6; i++ {
		js = append(js, v.job(fmt.Sprintf("short-%d", i), 96, 32))
	}
	for i, h := range v.submitTogether(js...) {
		v.checkEvents(js[i], v.collect(h))
	}
	firstLongToken := 0
	for _, en := range v.dev.entries() {
		if en.tag == js[0].Tag && en.flags&flagNoSample == 0 {
			firstLongToken = en.step
			break
		}
	}
	if firstLongToken == 0 {
		t.Fatal("large job never reached its first token")
	}
	for _, j := range js[4:] {
		produced := false
		for _, en := range v.dev.entries() {
			if en.tag == j.Tag && en.step < firstLongToken && en.flags&flagNoSample == 0 {
				produced = true
				break
			}
		}
		if !produced {
			t.Errorf("%s did not produce a token during prefill", j.Tag)
		}
	}
	v.checkEmpty()
}

// More jobs than the device holds, in many mixtures: every job gets the tokens of the reference, the device samples each of them once,
// and the oldest job that has not ended is in every Step, so none can wait for ever.
func TestCrowdedDevice(t *testing.T) {
	preempted := int64(0)
	for seed := int64(1); seed <= 20; seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			v := newEnv(t)
			v.dev.poolBlocks = 40 // 640 tokens
			v.cfg.PrefillChunk = 20 + rng.Intn(300)
			v.start()
			var js []*shared.Job
			left := map[string]int{} // the tokens that a job still has to get
			for i := 0; i < 16; i++ {
				js = append(js, v.seeded(fmt.Sprintf("j-%d", i), 1+rng.Intn(400), 1+rng.Intn(150), rng.Uint64()))
			}
			js = append(js, v.job("whole", 440, 201), v.job("last", 20, 20)) // "whole" needs every block of the device
			for _, j := range js {
				left[j.Tag] = j.MaxTokens
			}
			for i, h := range v.submitTogether(js...) {
				v.checkEvents(js[i], v.collect(h))
			}
			oldest := 0
			for i, c := range v.dev.stepCalls() {
				for left[js[oldest].Tag] == 0 {
					oldest++
				}
				if c.tags[0] != js[oldest].Tag {
					t.Fatalf("Step %d has the jobs %v, the oldest one that has not ended is %s", i+1, c.tags, js[oldest].Tag)
				}
				for k, tag := range c.tags {
					if c.step.Flags[k]&flagNoSample == 0 {
						left[tag]--
					}
				}
			}
			for tag, n := range left {
				if n != 0 {
					t.Errorf("the device sampled %d tokens too few for %s", n, tag)
				}
			}
			v.checkEmpty()
			preempted += v.obs.preempted.Load()
		})
	}
	if preempted == 0 {
		t.Fatal("no job was ever preempted: the device was not crowded")
	}
}

// A device failure while one job runs, one waits because it was preempted, and one has never had a place: each gets its whole output.
// The failure has cost everything that was on the device, so nothing that is written afterwards is due to the preemption.
func TestDeviceErrorWhileJobsWait(t *testing.T) {
	v := newEnv(t)
	v.dev.poolBlocks = 12
	v.dev.injectFault("Step", 30)
	v.start()
	js := []*shared.Job{v.job("runs", 80, 100), v.job("preempted", 80, 100), v.job("waits", 80, 20)}
	for i, h := range v.submitTogether(js...) {
		v.checkEvents(js[i], v.collect(h))
		if n := v.dev.producedFor(js[i].Tag); n != js[i].MaxTokens {
			t.Fatalf("the device sampled %d tokens for %s, want %d", n, js[i].Tag, js[i].MaxTokens)
		}
	}
	v.checkOpenings([]string{"runs", "preempted"}, []string{"runs"}, []string{"preempted"}, []string{"waits"})
	if r, p := v.dev.resetCount(), v.obs.preempted.Load(); r != 2 || p != 0 {
		t.Fatalf("%d Resets and %d preemptions, want 2 (one of them at the start-up) and none", r, p)
	}
	v.checkEmpty()
}
