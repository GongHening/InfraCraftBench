// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"f2ref/internal/link"
	"f2ref/internal/shared"
)

// ---- a worker for the tests ----

// fakeWorker speaks the protocol of package link on a real port. Token n of every job is 1000+n with the text "n ", at whichever worker,
// so a job that moves from one to the other has to get the tokens it would have got at one.
type fakeWorker struct {
	t    *testing.T
	name string
	addr string
	srv  *http.Server
	end  chan struct{} // closed at the end of the test

	mu     sync.Mutex
	start  time.Time
	state  link.State
	hits   int            // the blocks it claims to have of every prompt
	refuse int            // the status with which it refuses jobs; 0: it takes them
	deaf   bool           // it accepts connections and answers nothing
	act    map[int]action // what it does instead of sending token n; the entry is used once
	always action         // the same for every token that act has no entry for
	jobs   []*fakeJob
}

type action int

const (
	sendToken action = iota
	breakOff         // the connection breaks
	giveUp           // the engine gives the job up
	freeze           // nothing more is sent
	hold             // heartbeats, and no token
	leave            // the worker shuts down; heartbeats follow, and no token
)

type fakeJob struct {
	shared.Job
	gone chan struct{} // closed when the answer has ended
}

func newWorker(t *testing.T, name string) *fakeWorker {
	t.Helper()
	w := &fakeWorker{t: t, name: name, addr: "127.0.0.1:0", end: make(chan struct{}), act: make(map[int]action)}
	w.state = link.State{Started: true, Loaded: true, ContextLimit: 8192, BlockTokens: 16, KVTokens: 21504, Slowdown: 1}
	w.listen()
	t.Cleanup(func() {
		close(w.end)
		w.srv.Close()
	})
	return w
}

// listen starts the process, at the address it had before if there was one.
func (w *fakeWorker) listen() {
	w.t.Helper()
	ln, err := net.Listen("tcp", w.addr)
	if err != nil {
		w.t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc(link.JobsPath, w.serveJob)
	mux.HandleFunc(link.SettlePath, func(rw http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(rw, "{}") })
	mux.HandleFunc(link.StatePath, func(rw http.ResponseWriter, r *http.Request) { w.answer(rw, r, w.now()) })
	mux.HandleFunc(link.MatchPath, func(rw http.ResponseWriter, r *http.Request) {
		var o link.Offer
		o.State = w.now()
		w.locked(func() { o.HitBlocks = w.hits })
		w.answer(rw, r, o)
	})
	mux.HandleFunc(link.FlushPath, func(rw http.ResponseWriter, r *http.Request) {
		if n := w.now().Figures.KVBlocksUsed; n >= 0 {
			w.answer(rw, r, link.Flushed{KVBlocksUsed: n})
		} else {
			http.Error(rw, "the engine does not answer", http.StatusServiceUnavailable)
		}
	})
	w.locked(func() {
		w.addr, w.srv, w.start = ln.Addr().String(), &http.Server{Handler: mux}, time.Now()
	})
	go w.srv.Serve(ln)
}

func (w *fakeWorker) locked(do func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	do()
}

func (w *fakeWorker) now() link.State {
	w.mu.Lock()
	defer w.mu.Unlock()
	s := w.state
	s.Boot, s.Uptime = w.start.UnixNano(), int64(time.Since(w.start))
	return s
}

func (w *fakeWorker) answer(rw http.ResponseWriter, r *http.Request, v any) {
	w.mu.Lock()
	deaf := w.deaf
	w.mu.Unlock()
	if deaf {
		select {
		case <-r.Context().Done():
		case <-w.end:
		}
		return
	}
	_ = json.NewEncoder(rw).Encode(v)
}

func (w *fakeWorker) serveJob(rw http.ResponseWriter, r *http.Request) {
	j := &fakeJob{gone: make(chan struct{})}
	defer close(j.gone)
	raw, err := io.ReadAll(r.Body)
	if err == nil {
		err = json.Unmarshal(raw, &j.Job)
	}
	if err != nil {
		w.t.Errorf("%s: %v", w.name, err)
		return
	}
	var refuse int
	w.locked(func() {
		w.jobs = append(w.jobs, j)
		refuse = w.refuse
	})
	if refuse != 0 {
		rw.WriteHeader(refuse)
		return
	}
	line := func(l link.Line) {
		_ = json.NewEncoder(rw).Encode(l)
		_ = http.NewResponseController(rw).Flush()
	}
	rest := func(beats bool) { // until the gateway goes away
		for {
			select {
			case <-r.Context().Done():
				return
			case <-w.end:
				return
			case <-time.After(link.Heartbeat):
				if beats {
					line(link.Line{})
				}
			}
		}
	}
	line(link.Line{})
	for n := len(j.Known) + 1; n <= j.MaxTokens && r.Context().Err() == nil; n++ {
		var what action
		w.locked(func() {
			what = w.always
			if a, planned := w.act[n]; planned {
				delete(w.act, n)
				what = a
			}
		})
		switch what {
		case sendToken:
			l := link.Line{Index: n, Token: uint32(1000 + n), Text: fmt.Sprintf("%d ", n)}
			if n == j.MaxTokens {
				l.Finish = "length"
			}
			line(l)
		case breakOff:
			panic(http.ErrAbortHandler)
		case giveUp:
			line(link.Line{Failed: true})
			return
		case freeze:
			rest(false)
			return
		case hold:
			rest(true)
			return
		case leave:
			w.locked(func() { w.state.Leaving = true })
			line(link.Line{Leaving: true})
			rest(true)
			return
		}
	}
}

// taken lists the jobs that the worker has got.
func (w *fakeWorker) taken() []*fakeJob {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.jobs)
}

// ---- a fleet on fake workers ----

func newFleet(t *testing.T, workers ...*fakeWorker) *Fleet {
	t.Helper()
	cfg := Config{Model: "m", Silence: 500 * time.Millisecond, MoveDelay: 250 * time.Millisecond, Patience: 500 * time.Millisecond}
	for _, w := range workers {
		cfg.Workers = append(cfg.Workers, Worker{Node: w.name, Addr: w.addr})
	}
	f, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := f.Close(ctx); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	f.Start()
	waitFor(t, "the replicas", func() bool { return f.count(func(r *replica) bool { return r.alive }) == len(workers) })
	return f
}

func (f *Fleet) count(of func(r *replica) bool) (n int) {
	f.locked(func() {
		for _, r := range f.replicas {
			if of(r) {
				n++
			}
		}
	})
	return n
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
	}
}

func newJob(tag string, prompt, maxTokens int) *shared.Job {
	return &shared.Job{Tag: tag, Prompt: make([]uint32, prompt), MaxTokens: maxTokens,
		Sampling: shared.Sampling{Temperature: 0.5, TopP: 0.9, Seed: 1<<63 + 7}, Stops: []string{"a", "\x00"}}
}

func submit(t *testing.T, f *Fleet, j *shared.Job) *shared.Handle {
	t.Helper()
	h, err := f.Submit(j)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func collect(t *testing.T, h *shared.Handle) []shared.Event {
	t.Helper()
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
			t.Fatalf("the events of the job do not end (%d so far)", len(out))
		}
	}
}

// checkTokens checks that the job has got its tokens 1 to n, each once and in order, and nothing else; the last one is final if the job
// has all of them.
func checkTokens(t *testing.T, j *shared.Job, evs []shared.Event, n int) {
	t.Helper()
	if len(evs) != n {
		t.Fatalf("%s: %d events, want %d: %+v", j.Tag, len(evs), n, evs)
	}
	for i, ev := range evs {
		want := shared.Event{Index: i + 1, Token: uint32(1001 + i), Text: fmt.Sprintf("%d ", i+1), At: ev.At}
		if i+1 == j.MaxTokens {
			want.Final, want.Finish = true, "length"
		}
		if ev != want || ev.At.IsZero() {
			t.Fatalf("%s: event %d is %+v, want %+v", j.Tag, i+1, ev, want)
		}
	}
}

func known(n int) []uint32 {
	var out []uint32
	for i := range n {
		out = append(out, uint32(1001+i))
	}
	return out
}

// ---- tests ----

func TestAJobReachesTheWorkerAsItIs(t *testing.T) {
	w := newWorker(t, "a")
	f := newFleet(t, w)
	j := newJob("j", 40, 30)
	checkTokens(t, j, collect(t, submit(t, f, j)), 30)
	got := w.taken()
	if len(got) != 1 {
		t.Fatalf("the worker got %d jobs", len(got))
	}
	if !reflect.DeepEqual(got[0].Job, *j) {
		t.Fatalf("the worker got %+v, want %+v", got[0].Job, *j)
	}
	if !f.Idle() {
		t.Error("the fleet is not idle after its only job")
	}
	f.locked(func() {
		if r := f.replicas[0]; r.active != 0 || r.contexts != 0 || r.pending != 0 || r.blocks() != 0 {
			t.Errorf("after the job the replica counts %d jobs, %d tokens of context, %d to write and %d blocks of KV", r.active, r.contexts, r.pending, r.blocks())
		}
	})
}

// Whatever happens to a worker, and at whichever token: the job goes on at another one with the tokens that have arrived, and its events
// are those of a job that was never disturbed.
func TestAJobGoesOnAtAnotherWorker(t *testing.T) {
	for name, what := range map[string]action{"broken connection": breakOff, "given up": giveUp, "silence": freeze, "shutdown": leave} {
		for _, n := range []int{1, 2, 9, 10} {
			t.Run(fmt.Sprintf("%s at token %d", name, n), func(t *testing.T) {
				a, b := newWorker(t, "a"), newWorker(t, "b")
				a.act[n] = what
				f := newFleet(t, a, b)
				j := newJob("j", 40, 10)
				begin := time.Now()
				checkTokens(t, j, collect(t, submit(t, f, j)), 10)
				if took := time.Since(begin); took > 3*time.Second {
					t.Errorf("the job took %v", took)
				}
				first, second := a.taken(), b.taken()
				if len(first) != 1 || len(second) != 1 {
					t.Fatalf("the workers got %d and %d jobs, want one each", len(first), len(second))
				}
				want := *j
				want.Known = known(n - 1)
				if !reflect.DeepEqual(second[0].Job, want) {
					t.Errorf("the second worker got %+v, want %+v", second[0].Job, want)
				}
				select {
				case <-first[0].gone:
				case <-time.After(5 * time.Second):
					t.Error("the first worker still has the job")
				}
			})
		}
	}
}

// Consecutive planned restarts can move one stream twice, including when the
// current replica was itself the replacement for an earlier one.
func TestConsecutiveDeparturesKeepAllKnownTokens(t *testing.T) {
	a, b, c := newWorker(t, "one"), newWorker(t, "two"), newWorker(t, "three")
	a.act[3], b.act[5] = leave, leave
	f := newFleet(t, a, b, c)
	j := newJob("continued", 80, 9)
	checkTokens(t, j, collect(t, submit(t, f, j)), 9)
	for i, w := range []*fakeWorker{a, b, c} {
		got := w.taken()
		if len(got) != 1 || !slices.Equal(got[0].Known, known(2*i)) || got[0].Sampling != j.Sampling || got[0].Tag != j.Tag {
			t.Fatalf("%s did not receive the original request with %d known tokens", w.name, 2*i)
		}
	}
}

// A process that is gone refuses connections: no job goes there until it is back.
func TestAWorkerThatIsGoneAndBack(t *testing.T) {
	a, b := newWorker(t, "a"), newWorker(t, "b")
	b.act[5] = hold
	f := newFleet(t, a, b)
	f.locked(func() { f.next = 1 })
	j := newJob("moves", 40, 10)
	h := submit(t, f, j)
	for range 4 {
		<-h.Events
	}
	b.srv.Close()
	rest := collect(t, h)
	if len(rest) != 6 || rest[0].Index != 5 || !rest[5].Final {
		t.Fatalf("after the end of its worker the job got %+v", rest)
	}
	waitFor(t, "the loss to be noticed", func() bool { return !f.Loaded() })
	for range 4 {
		j := newJob("next", 40, 5)
		checkTokens(t, j, collect(t, submit(t, f, j)), 5)
	}
	if n := len(b.taken()); n != 1 {
		t.Errorf("the worker that is gone got %d jobs", n)
	}
	b.listen()
	waitFor(t, "the worker to come back", f.Loaded)
	for range 2 {
		j := newJob("both", 40, 5)
		checkTokens(t, j, collect(t, submit(t, f, j)), 5)
	}
	if n := len(b.taken()); n != 2 {
		t.Errorf("the worker that is back got %d jobs, want one of the last two", n-1)
	}
}

// A process that hangs accepts connections and answers nothing. It holds up no job for long.
func TestAWorkerThatHangs(t *testing.T) {
	a, b := newWorker(t, "a"), newWorker(t, "b")
	f := newFleet(t, a, b)
	a.locked(func() { a.deaf, a.always = true, freeze })
	var hs []*shared.Handle
	j := newJob("j", 40, 5)
	begin := time.Now()
	for range 6 {
		hs = append(hs, submit(t, f, j))
	}
	for _, h := range hs {
		checkTokens(t, j, collect(t, h), 5)
	}
	if took := time.Since(begin); took > 3*time.Second {
		t.Errorf("the jobs took %v", took)
	}
	waitFor(t, "the loss to be noticed", func() bool { return !f.Loaded() })
	a.locked(func() { a.deaf, a.always = false, sendToken })
	waitFor(t, "the worker to answer again", f.Loaded)
}

// A job stays at a worker that shuts down when there is no better place: when no other replica can take it, and when the whole server
// shuts down.
func TestAJobStaysWhereItIs(t *testing.T) {
	for name, setUp := range map[string]func(f *Fleet, other *fakeWorker){
		"the server shuts down":        func(f *Fleet, _ *fakeWorker) { f.Settle() },
		"the other worker leaves too":  func(_ *Fleet, other *fakeWorker) { other.state.Leaving = true },
		"the other device is faulted":  func(_ *Fleet, other *fakeWorker) { other.state.Loaded = false },
		"the other worker is starting": func(_ *Fleet, other *fakeWorker) { other.state.Loaded, other.state.Started = false, false },
	} {
		t.Run(name, func(t *testing.T) {
			a, b := newWorker(t, "a"), newWorker(t, "b")
			a.act[3] = leave
			f := newFleet(t, a, b)
			b.locked(func() { setUp(f, b) })
			waitFor(t, "the state of the other worker", func() bool {
				want := b.now()
				return f.count(func(r *replica) bool {
					return r.Node == "b" && r.state.Leaving == want.Leaving && r.state.Loaded == want.Loaded
				}) == 1
			})
			h := submit(t, f, newJob("stays", 40, 10))
			<-h.Events
			<-h.Events
			select {
			case ev, ok := <-h.Events:
				t.Fatalf("the job has moved: %+v %v", ev, ok)
			case <-time.After(1200 * time.Millisecond):
			}
			if n := len(b.taken()); n != 0 {
				t.Errorf("the other worker got %d jobs", n)
			}
			f.Cancel(h)
			if evs := collect(t, h); len(evs) != 0 {
				t.Errorf("after the cancel: %+v", evs)
			}
		})
	}
}

// No replica takes the job: a job that has not begun may be sent again by its client, one that has begun has failed.
func TestNoReplicaTakesTheJob(t *testing.T) {
	a := newWorker(t, "a")
	a.refuse = http.StatusServiceUnavailable
	f := newFleet(t, a)
	begin := time.Now()
	evs := collect(t, submit(t, f, newJob("new", 40, 10)))
	if len(evs) != 1 || !errors.Is(evs[0].Err, shared.ErrNotReady) {
		t.Fatalf("a job that has not begun got %+v", evs)
	}
	if took := time.Since(begin); took < 400*time.Millisecond || took > 5*time.Second {
		t.Errorf("the fleet gave up after %v, its patience is 500 ms", took)
	}
	a.locked(func() { a.refuse = 0; a.act[4] = hold })
	h := submit(t, f, newJob("begun", 40, 10))
	for range 3 {
		<-h.Events
	}
	a.srv.Close()
	if evs := collect(t, h); len(evs) != 1 || !errors.Is(evs[0].Err, shared.ErrDevice) {
		t.Fatalf("a job that has begun got %+v", evs)
	}
}

// A job that no replica survives is given up; one that gets a token at each of them goes on.
func TestLossesInARow(t *testing.T) {
	a, b := newWorker(t, "a"), newWorker(t, "b")
	a.always, b.always = breakOff, breakOff
	f := newFleet(t, a, b)
	evs := collect(t, submit(t, f, newJob("fatal", 40, 10)))
	if len(evs) != 1 || !errors.Is(evs[0].Err, shared.ErrDevice) {
		t.Fatalf("a job that every worker loses got %+v", evs)
	}
	if n := len(a.taken()) + len(b.taken()); n != 1+maxLosses {
		t.Errorf("the job was sent %d times, want %d", n, 1+maxLosses)
	}
	for _, w := range []*fakeWorker{a, b} {
		w.locked(func() {
			w.always = sendToken
			for n := 2; n <= 10; n++ {
				w.act[n] = breakOff // so the job loses both workers before it gets this token
			}
		})
	}
	j := newJob("tough", 40, 10)
	checkTokens(t, j, collect(t, submit(t, f, j)), 10)
}

func TestCancelReachesTheWorker(t *testing.T) {
	a := newWorker(t, "a")
	a.act[3] = hold
	f := newFleet(t, a)
	h := submit(t, f, newJob("j", 40, 10))
	<-h.Events
	<-h.Events
	begin := time.Now()
	f.Cancel(h)
	f.Cancel(h)
	if evs := collect(t, h); len(evs) != 0 {
		t.Fatalf("after the cancel: %+v", evs)
	}
	select {
	case <-a.taken()[0].gone:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker still has the job")
	}
	if took := time.Since(begin); took > time.Second {
		t.Errorf("the cancel took %v", took)
	}
}

func TestStateOfTheFleet(t *testing.T) {
	a, b := newWorker(t, "a"), newWorker(t, "b")
	for _, w := range []*fakeWorker{a, b} {
		w.state = link.State{}
	}
	f := newFleet(t, a, b)
	if _, err := f.Submit(newJob("early", 40, 10)); !errors.Is(err, shared.ErrNotReady) || f.Started() || f.Loaded() || f.ContextLimit() != 0 {
		t.Fatalf("before any model is loaded: Submit says %v, started %t, loaded %t, limit %d", err, f.Started(), f.Loaded(), f.ContextLimit())
	}
	ready := link.State{Started: true, Loaded: true, ContextLimit: 8192, BlockTokens: 16, KVTokens: 21504}
	a.locked(func() { a.state = ready })
	waitFor(t, "the first replica", f.Started)
	if f.Loaded() || f.ContextLimit() != 8192 || f.BlockTokens() != 16 {
		t.Errorf("one of two replicas is ready: loaded %t, limit %d, block size %d", f.Loaded(), f.ContextLimit(), f.BlockTokens())
	}
	j := newJob("j", 40, 5)
	for range 3 {
		checkTokens(t, j, collect(t, submit(t, f, j)), 5)
	}
	if n := len(b.taken()); n != 0 {
		t.Errorf("the replica without a model got %d jobs", n)
	}
	b.locked(func() { b.state = ready })
	waitFor(t, "both replicas", f.Loaded)
	b.locked(func() { b.state.Loaded = false }) // a device in recovery
	waitFor(t, "the recovery to show", func() bool { return !f.Loaded() })
	if !f.Started() {
		t.Error("the fleet is not started while one device recovers")
	}
	if err := f.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Submit(j); !errors.Is(err, shared.ErrShuttingDown) {
		t.Errorf("Submit after Close: %v", err)
	}
}

// The counters of a process that has ended stay in the sum, and its gauges do not.
func TestFigures(t *testing.T) {
	a, b := newWorker(t, "a"), newWorker(t, "b")
	a.state.Figures = shared.Figures{TokensGenerated: 100, Preemptions: 2, PrefixHitTokens: 64, QueueDepth: 1, KVBlocksUsed: 7, CacheBlocks: 5}
	b.state.Figures = shared.Figures{TokensGenerated: 10, KVBlocksUsed: 3}
	f := newFleet(t, a, b)
	check := func(what string, want shared.Figures, up bool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if got, ok := f.Figures(ctx); got != want || ok != up {
			t.Errorf("%s: %+v %t, want %+v %t", what, got, ok, want, up)
		}
	}
	check("both", shared.Figures{TokensGenerated: 110, Preemptions: 2, PrefixHitTokens: 64, QueueDepth: 1, KVBlocksUsed: 10, CacheBlocks: 5}, true)

	a.srv.Close()
	check("one is gone", shared.Figures{TokensGenerated: 110, Preemptions: 2, PrefixHitTokens: 64, KVBlocksUsed: 3}, true)
	a.locked(func() { a.state.Figures = shared.Figures{TokensGenerated: 1, KVBlocksUsed: 2} })
	a.listen()
	waitFor(t, "the new process", f.Loaded)
	check("a new process", shared.Figures{TokensGenerated: 111, Preemptions: 2, PrefixHitTokens: 64, KVBlocksUsed: 5}, true)

	a.srv.Close()
	b.srv.Close()
	waitFor(t, "the loss of both", func() bool { return f.count(func(r *replica) bool { return r.alive }) == 0 })
	check("none", shared.Figures{TokensGenerated: 111, Preemptions: 2, PrefixHitTokens: 64}, false)
}

func TestFlush(t *testing.T) {
	a, b := newWorker(t, "a"), newWorker(t, "b")
	a.state.Figures.KVBlocksUsed, b.state.Figures.KVBlocksUsed = 3, 4
	f := newFleet(t, a, b)
	flush := func() (int, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return f.Flush(ctx)
	}
	if n, err := flush(); n != 7 || err != nil {
		t.Errorf("%d blocks and %v, want 7", n, err)
	}
	a.srv.Close()
	f.replicas[0].client.CloseIdleConnections()
	if n, err := flush(); n != 4 || err != nil { // whether the fleet has noticed the loss already or not
		t.Errorf("without the first worker: %d blocks and %v, want 4", n, err)
	}
	b.locked(func() { b.state.Figures.KVBlocksUsed = -1 }) // it refuses the flush
	if _, err := flush(); err == nil {
		t.Error("a flush that a worker refuses succeeds")
	}
}

func TestNewNeedsWorkers(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Error("a fleet without workers")
	}
}
