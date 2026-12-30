// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"f2ref/internal/shared"
)

// env is an engine on a fake device with everything a test needs.
type env struct {
	t        *testing.T
	dev      *fakeDev
	obs      *obsRec
	cfg      Config
	eng      *Engine
	tb       [][]byte
	exitCode atomic.Int32
	logs     *syncBuf
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// newEnv prepares an engine on a fake device whose model is loaded already. Tests change v.dev and v.cfg, then call start.
func newEnv(t *testing.T) *env {
	t.Helper()
	dev := newFake(t)
	dev.loaded0 = true
	v := &env{t: t, dev: dev, obs: &obsRec{}, tb: byteTokens(), logs: &syncBuf{}}
	v.cfg = Config{
		ModelID: "sim-7b-v1", ModelPath: "/models/sim-7b-v1", VocabFingerprint: dev.vocabFP,
		NewStream: refFactory(v.tb), IdlePoll: 20 * time.Millisecond, CheckInvariants: true,
		Obs: v.obs, Log: slog.New(slog.NewTextHandler(v.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Exit: func(code int) { v.exitCode.Store(int32(code)) },
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("engine log:\n%s", v.logs.String())
		}
	})
	return v
}

// build creates the engine without starting it.
func (v *env) build() *Engine {
	v.t.Helper()
	v.eng = New(v.dev, v.cfg)
	v.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := v.eng.Close(ctx); err != nil {
			v.t.Errorf("Close: %v", err)
		}
	})
	return v.eng
}

// start builds, starts and waits until the engine is started.
func (v *env) start() *Engine {
	v.t.Helper()
	e := v.build()
	e.Start()
	v.waitFor("the engine to start", e.Started)
	return e
}

func (v *env) waitFor(what string, cond func() bool) {
	v.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			v.t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// promptFor makes a deterministic prompt of n lower-case letters (single-byte tokens) that depends on the tag.
func promptFor(tag string, n int) []uint32 {
	h := uint64(14695981039346656037)
	for _, c := range []byte(tag) {
		h = (h ^ uint64(c)) * 1099511628211
	}
	p := make([]uint32, n)
	for i := range p {
		h = mix(h, uint64(i))
		p[i] = 16 + 'a' + uint32(h%26)
	}
	return p
}

func (v *env) job(tag string, promptLen, maxTokens int) *shared.Job {
	return &shared.Job{Tag: tag, Prompt: promptFor(tag, promptLen), MaxTokens: maxTokens,
		Sampling: shared.Sampling{Temperature: 0, TopP: 1}}
}

func (v *env) seeded(tag string, promptLen, maxTokens int, seed uint64) *shared.Job {
	j := v.job(tag, promptLen, maxTokens)
	j.Sampling = shared.Sampling{Temperature: 1, TopP: 1, Seed: seed}
	return j
}

// following returns a job whose prompt has the first n tokens of another one and then more tokens of its own.
func (v *env) following(j *shared.Job, n int, tag string, more, maxTokens int) *shared.Job {
	f := v.job(tag, more, maxTokens)
	f.Prompt = append(slices.Clone(j.Prompt[:n]), f.Prompt...)
	return f
}

// hold stops the engine between two rounds until release is called: it waits there for somebody to take the answer of a flush, which
// has emptied the prefix cache.
func hold(t *testing.T, e *Engine) (release func()) {
	t.Helper()
	fr := &flushReq{done: make(chan flushRes)}
	e.flushCh <- fr
	for deadline := time.Now().Add(10 * time.Second); len(e.flushCh) > 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the engine does not take the flush")
		}
	}
	return func() { <-fr.done }
}

// submitTogether submits the jobs so that one admission finds them all.
func (v *env) submitTogether(js ...*shared.Job) []*shared.Handle {
	v.t.Helper()
	defer hold(v.t, v.eng)()
	hs := make([]*shared.Handle, len(js))
	for i, j := range js {
		hs[i] = v.submit(j)
	}
	return hs
}

func (v *env) submit(j *shared.Job) *shared.Handle {
	v.t.Helper()
	h, err := v.eng.Submit(j)
	if err != nil {
		v.t.Fatalf("Submit(%s): %v", j.Tag, err)
	}
	return h
}

// collect reads the events of a job until the engine closes the channel.
func (v *env) collect(h *shared.Handle) []shared.Event {
	v.t.Helper()
	var out []shared.Event
	timeout := time.After(20 * time.Second)
	for {
		select {
		case ev, ok := <-h.Events:
			if !ok {
				return out
			}
			out = append(out, ev)
		case <-timeout:
			v.t.Fatalf("timeout reading the events of job %d (have %d)", h.ID, len(out))
		}
	}
}

func tokensOf(evs []shared.Event) []uint32 {
	var out []uint32
	for _, e := range evs {
		if e.Err == nil {
			out = append(out, e.Token)
		}
	}
	return out
}

// expected is what the card's driver makes of the flat reference tokens of a job: the events the engine must produce, those of the
// known tokens excepted.
func (v *env) expected(j *shared.Job) []shared.Event {
	toks := refTokens(j.Prompt, j.Sampling.Seed, j.Sampling.Temperature, j.MaxTokens, v.dev.eosEvery, v.dev.eos, v.dev.forced[j.Tag])
	return driveRef(v.tb, toks, j.Stops, j.MaxTokens, v.dev.eos)[len(j.Known):]
}

// driveRef runs the stream algorithm over tokens the way tokenizer.md Section 6.2 does and returns the events.
func driveRef(tb [][]byte, toks []uint32, stops []string, maxTokens int, eos uint32) []shared.Event {
	s := newRefStream(tb, stops)
	var out []shared.Event
	for i, t := range toks {
		ev := shared.Event{Index: i + 1, Token: t}
		if t == eos {
			ev.Text, ev.Final, ev.Finish = s.Finish(), true, "stop"
		} else {
			ev.Text = s.Push(t)
			if s.Stopped() {
				ev.Final, ev.Finish = true, "stop"
			} else if i+1 == maxTokens {
				ev.Text += s.Finish()
				ev.Final, ev.Finish = true, "length"
			}
		}
		out = append(out, ev)
		if ev.Final {
			break
		}
	}
	return out
}

func (v *env) checkEvents(j *shared.Job, got []shared.Event) {
	v.t.Helper()
	want := v.expected(j)
	if len(got) != len(want) {
		v.t.Fatalf("job %s: %d events, want %d (tokens %v, want %v)", j.Tag, len(got), len(want), tokensOf(got), tokensOf(want))
	}
	for i := range want {
		g, w := got[i], want[i]
		if g.Err != nil || g.Index != w.Index || g.Token != w.Token || g.Text != w.Text || g.Final != w.Final || g.Finish != w.Finish {
			v.t.Fatalf("job %s: event %d is %+v, want %+v", j.Tag, i+1, g, w)
		}
	}
}

// checkRest waits until the engine rests and checks that it has given back everything but the prefix cache by itself, and that its
// metrics say so. It returns the number of blocks in the cache.
func (v *env) checkRest() int {
	v.t.Helper()
	v.waitFor("the engine to be idle", v.eng.Idle)
	v.waitFor("the engine to wait", v.eng.parked.Load)
	cached := v.eng.CacheBlocks()
	if blocks, seqs, _, _ := v.dev.snapshot(); blocks != cached || seqs != 0 {
		v.t.Fatalf("at rest the device holds %d blocks and %d sequences; the prefix cache has %d blocks", blocks, seqs, cached)
	}
	if kv, depth := v.obs.kv.Load(), v.obs.qdepth.Load(); kv != int64(cached) || depth != 0 {
		v.t.Fatalf("at rest llm_kv_blocks_used is %d with %d blocks in the prefix cache, and the queue depth is %d", kv, cached, depth)
	}
	return cached
}

// checkEmpty is checkRest followed by a flush, after which nothing is left on the device.
func (v *env) checkEmpty() {
	v.t.Helper()
	v.checkRest()
	if n := v.flush(); n != 0 {
		v.t.Fatalf("after a flush at rest the engine holds %d blocks", n)
	}
	if n := v.checkRest(); n != 0 {
		v.t.Fatalf("%d blocks are in the prefix cache after the flush", n)
	}
}

func (v *env) flush() int {
	v.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	n, err := v.eng.Flush(ctx)
	if err != nil {
		v.t.Fatalf("Flush: %v", err)
	}
	return n
}

// opSeq lists the operations of the device calls in order (for assertions on the order of calls).
func opSeq(calls []fcall) []string {
	var out []string
	for _, c := range calls {
		out = append(out, c.op)
	}
	return out
}

func idx(calls []fcall, op string, nth int) int {
	k := 0
	for i, c := range calls {
		if c.op == op {
			k++
			if k == nth {
				return i
			}
		}
	}
	return -1
}

func dump(calls []fcall) string {
	var b bytes.Buffer
	for _, c := range calls {
		fmt.Fprintf(&b, "%s ", c)
	}
	return b.String()
}
