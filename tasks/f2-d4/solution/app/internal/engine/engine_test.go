// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	pb "f2ref/internal/pb"
	"f2ref/internal/shared"
)

// ent is one entry of a Step request.
type ent struct {
	seq                          uint64
	flags, pos, n, keep, nAppend uint32
}

func entsOf(r *pb.StepRequest) []ent {
	out := make([]ent, len(r.Seq))
	for i := range r.Seq {
		out[i] = ent{r.Seq[i], r.Flags[i], r.Pos[i], r.NIn[i], r.Keep[i], r.NAppend[i]}
	}
	return out
}

// ---- start-up ----

func TestStartupSequence(t *testing.T) {
	v := newEnv(t)
	v.dev.loaded0 = false
	e := v.build()
	if _, err := e.Submit(v.job("early", 6, 4)); !errors.Is(err, shared.ErrNotReady) {
		t.Fatalf("Submit before the start-up: %v, want ErrNotReady", err)
	}
	if e.Started() || e.Loaded() || e.ContextLimit() != 0 {
		t.Fatalf("before Start: started %v loaded %v limit %d", e.Started(), e.Loaded(), e.ContextLimit())
	}
	e.Start()
	v.waitFor("loaded", e.Loaded)
	want := []string{"GetDeviceInfo", "Reset", "GetDeviceInfo", "LoadModel", "GetDeviceInfo"}
	if got := opSeq(v.dev.callList()); len(got) < len(want) || !slices.Equal(got[:len(want)], want) {
		t.Fatalf("start-up calls %v, want %v", got, want)
	}
	if e.ContextLimit() != 8192 {
		t.Fatalf("context limit %d, want 8192", e.ContextLimit())
	}
}

func TestStartupModelAlreadyLoaded(t *testing.T) {
	v := newEnv(t)
	e := v.start()
	want := []string{"GetDeviceInfo", "Reset", "GetDeviceInfo"}
	if got := opSeq(v.dev.callList()); len(got) < len(want) || !slices.Equal(got[:len(want)], want) {
		t.Fatalf("start-up calls %v, want %v", got, want)
	}
	if v.dev.countOf("LoadModel") != 0 {
		t.Fatal("LoadModel was called although the model is loaded")
	}
	v.waitFor("loaded", e.Loaded)
}

func TestStartupModelDroppedByReset(t *testing.T) {
	v := newEnv(t)
	v.dev.resetDropsModel = true // a Reset that drops the model: the engine loads it again
	e := v.start()
	v.waitFor("loaded", e.Loaded)
	if v.dev.countOf("LoadModel") != 1 {
		t.Fatalf("LoadModel called %d times, want 1", v.dev.countOf("LoadModel"))
	}
}

func TestContextLimitSmallPool(t *testing.T) {
	v := newEnv(t)
	v.dev.poolBlocks = 320 // the 16 GiB topology
	e := v.start()
	if e.ContextLimit() != 5120 {
		t.Fatalf("context limit %d, want 5120", e.ContextLimit())
	}
	v2 := newEnv(t)
	v2.dev.blockTokens, v2.dev.poolBlocks, v2.dev.maxBlocksPerSeq = 32, 672, 256 // blocks of 32 tokens
	e2 := v2.start()
	if e2.ContextLimit() != 8192 {
		t.Fatalf("context limit with 32-token blocks %d, want 8192", e2.ContextLimit())
	}
}

func TestStartupWaitsForTheDevice(t *testing.T) {
	v := newEnv(t)
	v.dev.failOn["GetDeviceInfo"] = map[int]error{1: errTransport, 2: errTransport}
	e := v.build()
	e.startupRetry = 2 * time.Millisecond
	e.Start()
	v.waitFor("started after two failed handshakes", e.Started)
	if n := v.dev.countOf("GetDeviceInfo"); n < 3 {
		t.Fatalf("GetDeviceInfo called %d times, want at least 3", n)
	}
}

func TestStartupFatal(t *testing.T) {
	cases := map[string]func(v *env){
		"vocabulary fingerprint": func(v *env) { v.dev.vocabFP = 42 },
		"core semantics":         func(v *env) { v.dev.core = "simaccel-core/v9" },
		"major version":          func(v *env) { v.dev.major = 1 },
		"model not offered":      func(v *env) { v.cfg.ModelID = "sim-9b-v1" },
		"device without blocks":  func(v *env) { v.dev.poolBlocks = 0 },
		"version mismatch": func(v *env) {
			v.dev.failOn["GetDeviceInfo"] = map[int]error{1: appError("GetDeviceInfo", pb.Code_VERSION_MISMATCH, pb.Reason_REASON_VERSION, -1, "")}
		},
	}
	for name, mod := range cases {
		t.Run(name, func(t *testing.T) {
			v := newEnv(t)
			mod(v)
			e := v.build()
			e.Start()
			v.waitFor("the exit hook", func() bool { return v.exitCode.Load() == 1 })
			if e.Started() {
				t.Fatal("the engine started on a device it must not serve")
			}
			if _, err := e.Submit(v.job("x", 6, 4)); err == nil {
				t.Fatal("Submit succeeded")
			}
		})
	}
}

func TestSubmitErrors(t *testing.T) {
	v := newEnv(t)
	v.dev.poolBlocks = 100
	e := v.start()
	if _, err := e.Submit(&shared.Job{Tag: "a", MaxTokens: 4}); !errors.Is(err, ErrBadJob) {
		t.Fatalf("job without prompt: %v", err)
	}
	if _, err := e.Submit(&shared.Job{Tag: "a", Prompt: promptFor("a", 5), MaxTokens: 0}); !errors.Is(err, ErrBadJob) {
		t.Fatalf("job without tokens: %v", err)
	}
	if _, err := e.Submit(v.job("big", 1700, 1)); !errors.Is(err, ErrTooLarge) { // 107 blocks in a pool of 100
		t.Fatalf("job bigger than the pool: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := e.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Submit(v.job("late", 6, 4)); !errors.Is(err, shared.ErrShuttingDown) {
		t.Fatalf("Submit after Close: %v, want ErrShuttingDown", err)
	}
}

// ---- one job: the calls, the positions, the tokens ----

func TestSingleJobMatchesReference(t *testing.T) {
	v := newEnv(t)
	v.dev.eosEvery = 0
	v.start()
	j := v.seeded("req-1", 50, 40, 7)
	h := v.submit(j)
	evs := v.collect(h)
	v.checkEvents(j, evs)
	if len(evs) != 40 || !evs[39].Final || evs[39].Finish != "length" {
		t.Fatalf("%d events, last %+v", len(evs), evs[len(evs)-1])
	}
	for i, ev := range evs {
		if ev.At.IsZero() || ev.Index != i+1 {
			t.Fatalf("event %d: %+v", i, ev)
		}
	}
	if got := v.dev.producedFor("req-1"); got != 40 {
		t.Fatalf("the device produced %d tokens for the tag, the job has %d", got, 40)
	}
	alloc, seqs := v.settle()
	if seqs != 0 {
		t.Fatalf("%d sequences left open", seqs)
	}
	need := (50 + 40 - 1 + 15) / 16
	if alloc != need { // the reserve holds the blocks of the job (cap 336)
		t.Fatalf("%d blocks allocated on the device, want the %d of the reserve", alloc, need)
	}
	if v.obs.kv.Load() != int64(need) {
		t.Fatalf("llm_kv_blocks_used %d, device %d", v.obs.kv.Load(), alloc)
	}
	if v.obs.qdepth.Load() != 0 || v.obs.tokens.Load() != 40 {
		t.Fatalf("queue depth %d, tokens generated %d", v.obs.qdepth.Load(), v.obs.tokens.Load())
	}
	if n := v.flush(); n != 0 {
		t.Fatalf("Flush says %d blocks are held", n)
	}
	if a, _, _, _ := v.dev.snapshot(); a != 0 {
		t.Fatalf("%d blocks allocated after the flush", a)
	}
	// the calls: one prefill entry with the whole table, then decodes at pos = m+n-1 with keep = table length
	steps := v.dev.steps()
	if len(steps) != 40 {
		t.Fatalf("%d Steps, want 40", len(steps))
	}
	first := entsOf(steps[0])[0]
	if first.flags != 1 || first.pos != 0 || first.n != 50 || first.keep != 0 || first.nAppend != uint32(need) {
		t.Fatalf("first entry %+v", first)
	}
	for i, st := range steps[1:] {
		en := entsOf(st)
		if len(en) != 1 || en[0].flags != 0 || en[0].n != 1 || en[0].pos != uint32(50+i) || en[0].keep != uint32(need) || en[0].nAppend != 0 {
			t.Fatalf("decode %d: %+v (want pos %d keep %d)", i+1, en, 50+i, need)
		}
		if st.InTokens[0] != evs[i].Token { // the input of a decode is the token sampled last
			t.Fatalf("decode %d feeds token %d, the last sampled was %d", i+1, st.InTokens[0], evs[i].Token)
		}
	}
	// the sequence was opened with the tag and the sampling of the job
	var spec *pb.SeqSpec
	for _, c := range v.dev.callList() {
		if c.op == "OpenSeq" {
			spec = c.specs[0]
		}
	}
	if spec.RequestTag != "req-1" || spec.Model != 1 || spec.Lora != 0 || spec.Sampling.Seed != 7 || spec.Sampling.Temperature != 1 || spec.Sampling.TopP != 1 {
		t.Fatalf("OpenSeq spec %+v", spec)
	}
}

func TestPrefillIsChunkedAndNoSampleOnAllButTheLast(t *testing.T) {
	v := newEnv(t)
	v.start()
	j := v.job("long", 5000, 5)
	evs := v.collect(v.submit(j))
	v.checkEvents(j, evs)
	steps := v.dev.steps()
	if len(steps) != 3+4 {
		t.Fatalf("%d Steps, want 3 chunks + 4 decodes", len(steps))
	}
	need := uint32((5000 + 5 - 1 + 15) / 16)
	want := []ent{{flags: 3, pos: 0, n: 2048, keep: 0, nAppend: need}, {flags: 3, pos: 2048, n: 2048, keep: need}, {flags: 1, pos: 4096, n: 904, keep: need}}
	for i, w := range want {
		got := entsOf(steps[i])[0]
		got.seq = 0
		if got != w {
			t.Fatalf("chunk %d: %+v, want %+v", i, got, w)
		}
	}
	for i := 3; i < len(steps); i++ {
		if g := entsOf(steps[i])[0]; g.flags != 0 || g.n != 1 || g.pos != uint32(5000+i-3) {
			t.Fatalf("decode %d: %+v", i-2, g)
		}
	}
	// the device produced exactly the tokens of the job: the first two chunks did not sample
	if got := v.dev.producedFor("long"); got != 5 {
		t.Fatalf("the device produced %d tokens, want 5", got)
	}
}

func TestPrefillBudgetIsSharedByTheBatch(t *testing.T) {
	v := newEnv(t)
	v.cfg.PrefillChunk = 100
	v.cfg.FormWindow = 50 * time.Millisecond // both jobs in one batch
	v.cfg.IdlePoll = time.Hour
	v.start()
	a, b := v.job("a", 60, 3), v.job("b", 70, 3)
	hs := v.submitTogether(a, b)
	ha, hb := hs[0], hs[1]
	v.checkEvents(a, v.collect(ha))
	v.checkEvents(b, v.collect(hb))
	steps := v.dev.steps()
	// step 1: a takes 60, b the remaining 40 of the budget (NO_SAMPLE); step 2: b's last 30 (and a decodes)
	e1 := entsOf(steps[0])
	if len(e1) != 2 || e1[0].n != 60 || e1[0].flags != 1 || e1[1].n != 40 || e1[1].flags != 3 || e1[1].pos != 0 {
		t.Fatalf("step 1: %+v", e1)
	}
	e2 := entsOf(steps[1])
	if len(e2) != 2 || e2[0].flags != 0 || e2[0].pos != 60 || e2[1].flags != 1 || e2[1].pos != 40 || e2[1].n != 30 || e2[1].keep == 0 {
		t.Fatalf("step 2: %+v", e2)
	}
	for _, st := range steps {
		sum := 0
		for _, n := range st.NIn {
			sum += int(n)
		}
		if sum > 100+len(st.Seq) {
			t.Fatalf("a Step carries %d input tokens", sum)
		}
	}
}

func TestPrefillBudgetUsedUpSkipsTheJob(t *testing.T) {
	v := newEnv(t)
	v.cfg.PrefillChunk = 64
	v.cfg.FormWindow = 50 * time.Millisecond
	v.cfg.IdlePoll = time.Hour
	v.start()
	a, b := v.job("a", 64, 2), v.job("b", 10, 2)
	hs := v.submitTogether(a, b)
	ha, hb := hs[0], hs[1]
	v.checkEvents(a, v.collect(ha))
	v.checkEvents(b, v.collect(hb))
	e1 := entsOf(v.dev.steps()[0])
	if len(e1) != 1 { // b is not in the first Step: the budget is gone
		t.Fatalf("step 1: %+v", e1)
	}
}

// ---- batching: FIFO, reservation ----

func TestBatchIsFIFOAndNeverOvertakes(t *testing.T) {
	v := newEnv(t)
	v.dev.poolBlocks = 100
	v.cfg.FormWindow = 100 * time.Millisecond
	v.start()
	// needs: A 60, B 50, C 10 blocks; A and B do not fit together, and C must not overtake B
	a, b, c := v.job("A", 900, 61), v.job("B", 700, 101), v.job("C", 100, 61)
	hs := []*shared.Handle{v.submit(a), v.submit(b), v.submit(c)}
	for i, j := range []*shared.Job{a, b, c} {
		v.checkEvents(j, v.collect(hs[i]))
	}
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
	if len(opens) != 2 || !slices.Equal(opens[0], []string{"A"}) || !slices.Equal(opens[1], []string{"B", "C"}) {
		t.Fatalf("batches %v, want [A] then [B C]", opens)
	}
	// the second batch takes the reserve (25 blocks: a quarter of the pool) and asks for the rest in one call
	var allocs []uint32
	for _, call := range v.dev.callList() {
		if call.op == "AllocBlocks" {
			allocs = append(allocs, call.alloc)
		}
	}
	if !slices.Equal(allocs, []uint32{60, 35}) {
		t.Fatalf("AllocBlocks calls %v, want [60 35]", allocs)
	}
}

func TestReserveIsCapped(t *testing.T) {
	v := newEnv(t)
	v.start()
	j := v.job("big", 6390, 11) // 400 blocks
	v.checkEvents(j, v.collect(v.submit(j)))
	alloc, _ := v.settle()
	if alloc != 336 { // kv_blocks_total/4
		t.Fatalf("%d blocks stay allocated, want the 336 of the reserve cap", alloc)
	}
	var freed []uint32
	for _, c := range v.dev.callList() {
		if c.op == "FreeBlocks" {
			freed = c.blocks
		}
	}
	if len(freed) != 64 {
		t.Fatalf("FreeBlocks released %d blocks, want 64", len(freed))
	}
	if v.flush() != 0 {
		t.Fatal("flush did not release the reserve")
	}
}

func TestReserveCapFromConfig(t *testing.T) {
	v := newEnv(t)
	v.cfg.ReserveCap = 2
	v.start()
	j := v.job("x", 60, 5)
	v.checkEvents(j, v.collect(v.submit(j)))
	if alloc, _ := v.settle(); alloc != 2 {
		t.Fatalf("%d blocks stay allocated, want 2", alloc)
	}
}

func TestReserveFeedsTheNextBatch(t *testing.T) {
	v := newEnv(t)
	v.start()
	a := v.job("a", 100, 20) // 7 blocks
	v.checkEvents(a, v.collect(v.submit(a)))
	v.settle()
	before := v.dev.countOf("AllocBlocks")
	b := v.job("b", 90, 10) // 6 blocks: all from the reserve
	v.checkEvents(b, v.collect(v.submit(b)))
	if v.dev.countOf("AllocBlocks") != before {
		t.Fatal("the second job asked the device for blocks although the reserve had them")
	}
}

func TestOversizedBatchIsSplitAtTheDeviceLimit(t *testing.T) {
	v := newEnv(t)
	v.dev.maxBatch = 3
	v.cfg.FormWindow = 100 * time.Millisecond
	v.start()
	var js []*shared.Job
	var hs []*shared.Handle
	for i := 0; i < 7; i++ {
		j := v.job("job-"+string(rune('a'+i)), 20, 4)
		js = append(js, j)
		hs = append(hs, v.submit(j))
	}
	for i := range js {
		v.checkEvents(js[i], v.collect(hs[i]))
	}
	for _, st := range v.dev.steps() {
		if len(st.Seq) > 3 {
			t.Fatalf("a Step with %d entries, the device allows 3", len(st.Seq))
		}
	}
}

// ---- how a job ends ----

func TestEndings(t *testing.T) {
	letters := func(s string) []uint32 {
		var out []uint32
		for _, c := range []byte(s) {
			out = append(out, 16+uint32(c))
		}
		return out
	}
	eos := uint32(2)
	cases := []struct {
		name    string
		forced  []uint32
		stops   []string
		max     int
		count   int // events
		finish  string
		lastTxt string
		texts   []string
	}{
		{"length", letters("abc"), nil, 3, 3, "length", "c", []string{"a", "b", "c"}},
		{"eos in the middle", append(letters("ab"), eos), nil, 10, 3, "stop", "", []string{"a", "b", ""}},
		{"eos is the max_tokens-th token", append(letters("ab"), eos), nil, 3, 3, "stop", "", []string{"a", "b", ""}},
		{"stop completed by a token", letters("abcde"), []string{"cd"}, 10, 4, "stop", "", []string{"a", "b", "", ""}},
		{"stop completed by the max_tokens-th token", letters("abc"), []string{"bc"}, 3, 3, "stop", "", []string{"a", "", ""}},
		{"held text is released with finish", letters("abc"), []string{"cd"}, 3, 3, "length", "c", []string{"a", "b", "c"}},
		{"the first token is eos", []uint32{eos}, nil, 5, 1, "stop", "", []string{""}},
		{"multi-byte character split over tokens", []uint32{16 + 0xE4, 16 + 0xB8, 16 + 0xAD, 16 + 'x'}, nil, 4, 4, "length", "x", []string{"", "", "中", "x"}},
		{"incomplete character at max_tokens", []uint32{16 + 'a', 16 + 0xE4, 16 + 0xB8}, nil, 3, 3, "length", "�", []string{"a", "", "�"}},
		{"incomplete character at eos", []uint32{16 + 0xE4, eos}, nil, 5, 2, "stop", "�", []string{"", "�"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := newEnv(t)
			v.start()
			j := v.job("end", 30, tc.max)
			j.Stops = tc.stops
			v.dev.setForced("end", tc.forced...)
			evs := v.collect(v.submit(j))
			v.checkEvents(j, evs)
			if len(evs) != tc.count || evs[len(evs)-1].Finish != tc.finish || !evs[len(evs)-1].Final || evs[len(evs)-1].Text != tc.lastTxt {
				t.Fatalf("%d events, last %+v; want %d, %q, text %q", len(evs), evs[len(evs)-1], tc.count, tc.finish, tc.lastTxt)
			}
			for i, w := range tc.texts {
				if evs[i].Text != w {
					t.Fatalf("event %d text %q, want %q", i+1, evs[i].Text, w)
				}
			}
			// the job ended with its last event: the device sampled exactly that many tokens (no Step after the end)
			if got := v.dev.producedFor("end"); got != tc.count {
				t.Fatalf("the device produced %d tokens, the job has %d events", got, tc.count)
			}
			a, s := v.settle()
			if s != 0 || a == 0 && tc.count > 0 {
				t.Fatalf("after the end: %d blocks %d sequences", a, s)
			}
		})
	}
}

func TestFinishedJobIsNotInAnyLaterStep(t *testing.T) {
	v := newEnv(t)
	v.cfg.FormWindow = 50 * time.Millisecond
	v.cfg.IdlePoll = time.Hour
	v.start()
	short, long := v.job("short", 20, 2), v.job("long", 20, 12)
	hh := v.submitTogether(short, long)
	hs, hl := hh[0], hh[1]
	v.checkEvents(short, v.collect(hs))
	v.checkEvents(long, v.collect(hl))
	// short: 1 prefill + 1 decode = 2 Steps; long: 12 Steps; the first sequence of the OpenSeq reply is short's
	seqShort := uint64(0)
	for _, st := range v.dev.steps() {
		if len(st.Seq) == 2 {
			seqShort = st.Seq[0]
		}
	}
	if seqShort == 0 {
		t.Fatal("no Step with both jobs")
	}
	if n := v.dev.stepsWithSeq(seqShort); n != 2 {
		t.Fatalf("the short job is in %d Steps, want 2", n)
	}
}
