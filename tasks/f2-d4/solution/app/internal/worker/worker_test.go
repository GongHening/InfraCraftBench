// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"f2ref/internal/link"
	"f2ref/internal/prefix"
	"f2ref/internal/shared"
)

// fakeEngine has one job at a time, whose events the test sends.
type fakeEngine struct {
	events chan shared.Event

	mu        sync.Mutex
	started   bool
	submitErr error
	flushErr  error
	job       *shared.Job
	cancels   int
	flushes   int
	keys      []prefix.Key
}

func (e *fakeEngine) locked(do func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	do()
}

func (e *fakeEngine) Submit(j *shared.Job) (*shared.Handle, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.job = j
	return &shared.Handle{ID: 1, Events: e.events}, e.submitErr
}

func (e *fakeEngine) Cancel(*shared.Handle) { e.locked(func() { e.cancels++ }) }

func (e *fakeEngine) Flush(context.Context) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.flushes++
	return 9, e.flushErr
}

func (e *fakeEngine) Started() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.started
}

func (e *fakeEngine) Match(keys []prefix.Key) int {
	e.locked(func() { e.keys = keys })
	return 2
}

func (e *fakeEngine) Loaded() bool                { return e.Started() }
func (e *fakeEngine) ContextLimit() int           { return 8192 }
func (e *fakeEngine) Idle() bool                  { return true }
func (e *fakeEngine) Close(context.Context) error { return nil }
func (e *fakeEngine) Memory() (int, int)          { return 16, 1344 }
func (e *fakeEngine) CacheBlocks() int            { return 5 }
func (e *fakeEngine) Slowdown() float64           { return 1.25 }

func (e *fakeEngine) cancelled() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cancels
}

type env struct {
	t   *testing.T
	eng *fakeEngine
	s   *Server
	url string
}

func newEnv(t *testing.T) *env {
	t.Helper()
	v := &env{t: t, eng: &fakeEngine{started: true, events: make(chan shared.Event, 64)}}
	v.s = New(Config{Engine: v.eng, Figures: func() shared.Figures { return shared.Figures{TokensGenerated: 77, KVBlocksUsed: 8} }})
	ts := httptest.NewServer(v.s.Handler())
	t.Cleanup(ts.Close)
	t.Cleanup(ts.CloseClientConnections)
	v.url = ts.URL
	return v
}

func (v *env) send(ctx context.Context, method, path, body string) *http.Response {
	v.t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, v.url+path, strings.NewReader(body))
	if err != nil {
		v.t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		v.t.Fatal(err)
	}
	v.t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// ask sends a request that is answered at once; the status has to be the wanted one.
func (v *env) ask(method, path, body string, status int, answer any) {
	v.t.Helper()
	resp := v.send(context.Background(), method, path, body)
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		v.t.Fatal(err)
	}
	if resp.StatusCode != status {
		v.t.Fatalf("%s %s: %d %q, want %d", method, path, resp.StatusCode, raw, status)
	}
	if answer != nil {
		if err := json.Unmarshal(raw, answer); err != nil {
			v.t.Fatalf("%s %s: %q: %v", method, path, raw, err)
		}
	}
}

func (v *env) assignment(j *shared.Job) string {
	v.t.Helper()
	st := v.s.state()
	body, err := json.Marshal(link.Assignment{Job: *j, Boot: st.Boot, Uptime: st.Uptime})
	if err != nil {
		v.t.Fatal(err)
	}
	return string(body)
}

// start sends a job and returns its lines without the heartbeats; the channel is closed at the end of the answer.
func (v *env) start(ctx context.Context, j *shared.Job) <-chan link.Line {
	v.t.Helper()
	resp := v.send(ctx, "POST", link.JobsPath, v.assignment(j)) // comes back with the first line, before any token
	if resp.StatusCode != http.StatusOK {
		v.t.Fatalf("the job is answered with %s", resp.Status)
	}
	lines := make(chan link.Line, 64)
	go func() {
		defer close(lines)
		for dec := json.NewDecoder(resp.Body); ; {
			var l link.Line
			if dec.Decode(&l) != nil {
				return
			}
			if l != (link.Line{}) {
				lines <- l
			}
		}
	}()
	return lines
}

func (v *env) next(lines <-chan link.Line) (link.Line, bool) {
	v.t.Helper()
	select {
	case l, ok := <-lines:
		return l, ok
	case <-time.After(5 * time.Second):
		v.t.Fatal("no line for 5 s")
		return link.Line{}, false
	}
}

func (v *env) waitFor(what string, cond func() bool) {
	v.t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			v.t.Fatalf("timeout waiting for %s", what)
		}
	}
}

func TestAJobAndItsLines(t *testing.T) {
	v := newEnv(t)
	j := &shared.Job{Tag: "t", Prompt: []uint32{1, 5, 88, 7, 6}, Known: []uint32{9}, MaxTokens: 3, Sampling: shared.Sampling{Temperature: 1, TopP: 1, Seed: 1 << 63},
		Stops: []string{"x"}}
	lines := v.start(context.Background(), j)
	v.eng.events <- shared.Event{Index: 2, Token: 100, Text: "\u4e0b\"\n"}
	if l, ok := v.next(lines); !ok || l != (link.Line{Index: 2, Token: 100, Text: "\u4e0b\"\n"}) {
		t.Fatalf("the first token is %+v %t", l, ok)
	}
	v.eng.events <- shared.Event{Index: 3, Token: 0, Final: true, Finish: "length"}
	if l, ok := v.next(lines); !ok || l != (link.Line{Index: 3, Finish: "length"}) {
		t.Fatalf("the last token is %+v %t", l, ok)
	}
	select {
	case l, ok := <-lines:
		t.Fatalf("%+v %t before the job has ended", l, ok)
	case <-time.After(50 * time.Millisecond):
	}
	if v.s.IdleFor() != 0 {
		t.Error("the worker is idle before the job has ended")
	}
	close(v.eng.events)
	if l, ok := v.next(lines); ok {
		t.Fatalf("%+v after the end of the job", l)
	}
	v.waitFor("the worker to be idle", func() bool { return v.s.IdleFor() > 0 })
	if !reflect.DeepEqual(v.eng.job, j) {
		t.Errorf("the engine got %+v, want %+v", v.eng.job, j)
	}
	if n := v.eng.cancelled(); n != 0 {
		t.Errorf("a job that has ended was cancelled %d times", n)
	}
}

func TestAJobThatTheEngineGivesUp(t *testing.T) {
	v := newEnv(t)
	lines := v.start(context.Background(), &shared.Job{Tag: "t"})
	v.eng.events <- shared.Event{Err: shared.ErrDevice}
	close(v.eng.events)
	if l, ok := v.next(lines); !ok || l != (link.Line{Failed: true}) {
		t.Fatalf("the failure is %+v %t", l, ok)
	}
	if l, ok := v.next(lines); ok {
		t.Fatalf("%+v after the failure", l)
	}
}

// While a job has nothing to say, a line comes in every period of the heartbeat.
func TestHeartbeat(t *testing.T) {
	v := newEnv(t)
	resp := v.send(context.Background(), "POST", link.JobsPath, v.assignment(&shared.Job{Tag: "t"}))
	dec := json.NewDecoder(resp.Body)
	begin := time.Now()
	for i := range 4 {
		var l link.Line
		if err := dec.Decode(&l); err != nil || l != (link.Line{}) {
			t.Fatalf("line %d: %+v, %v", i+1, l, err)
		}
	}
	if took := time.Since(begin); took < 2*link.Heartbeat || took > 12*link.Heartbeat {
		t.Errorf("four lines took %v", took)
	}
}

// The gateway closes the connection: the job is cancelled at once, although it has nothing to send.
func TestTheGatewayGoesAway(t *testing.T) {
	v := newEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	v.start(ctx, &shared.Job{Tag: "t"})
	if n := v.eng.cancelled(); n != 0 {
		t.Fatalf("the job was cancelled %d times while the gateway follows it", n)
	}
	begin := time.Now()
	cancel()
	v.waitFor("the cancel", func() bool { return v.eng.cancelled() == 1 })
	if took := time.Since(begin); took > link.Heartbeat {
		t.Errorf("the cancel took %v", took)
	}
	v.waitFor("the worker to be idle", func() bool { return v.s.IdleFor() > 0 })
}

func TestLeave(t *testing.T) {
	v := newEnv(t)
	lines := v.start(context.Background(), &shared.Job{Tag: "t"})
	v.s.Leave()
	if l, ok := v.next(lines); !ok || l != (link.Line{Leaving: true}) {
		t.Fatalf("the notice is %+v %t", l, ok)
	}
	v.eng.events <- shared.Event{Index: 1, Token: 100, Text: "a"} // the job goes on, and the notice comes once
	if l, ok := v.next(lines); !ok || l.Index != 1 || l.Leaving {
		t.Fatalf("after the notice: %+v %t", l, ok)
	}
	var st link.State
	v.ask("GET", link.StatePath, "", 200, &st)
	if !st.Leaving {
		t.Error("the state does not say that the worker leaves")
	}
	if v.s.IdleFor() != 0 {
		t.Error("the worker is idle while the job runs")
	}
	close(v.eng.events)
	v.waitFor("the worker to be idle", func() bool { return v.s.IdleFor() > 0 })
	v.eng.events = make(chan shared.Event, 1) // a job that comes late is still served
	late := v.start(context.Background(), &shared.Job{Tag: "late"})
	if l, ok := v.next(late); !ok || !l.Leaving {
		t.Errorf("a late job gets %+v %t, want the notice", l, ok)
	}
}

func TestExpiredAssignmentIsNeverSubmitted(t *testing.T) {
	v := newEnv(t)
	st := v.s.state()
	for _, a := range []link.Assignment{
		{},
		{Boot: st.Boot - 1, Uptime: st.Uptime},
		{Boot: st.Boot, Uptime: st.Uptime - int64(staleAfter)},
	} {
		a.Job = shared.Job{Tag: "moved", Prompt: []uint32{1, 5, 7, 6}, MaxTokens: 10}
		body, err := json.Marshal(a)
		if err != nil {
			t.Fatal(err)
		}
		v.ask("POST", link.JobsPath, string(body), http.StatusServiceUnavailable, nil)
	}
	v.eng.locked(func() {
		if v.eng.job != nil {
			t.Error("a stale assignment reached the device")
		}
	})
}

func TestWorkerDrainRespectsScopeOfSIGTERM(t *testing.T) {
	for _, global := range []bool{false, true} {
		v := newEnv(t)
		lines := v.start(context.Background(), &shared.Job{Tag: "running"})
		v.s.Leave()
		if l, ok := v.next(lines); !ok || !l.Leaving {
			t.Fatalf("missing shutdown notice: %+v", l)
		}
		if global {
			v.ask("POST", link.SettlePath, "", http.StatusOK, nil)
		}
		if v.s.Drained(0) {
			t.Fatal("worker abandoned an active assignment before handoff")
		}
		v.s.mu.Lock()
		v.s.left = time.Now().Add(-restartDrain)
		v.s.mu.Unlock()
		if v.s.Drained(0) == global {
			t.Fatalf("drain after the restart deadline, global shutdown = %v", global)
		}
		close(v.eng.events)
		v.waitFor("the worker to drain", func() bool { return v.s.Drained(0) })
	}
}

func TestRefusedJobs(t *testing.T) {
	v := newEnv(t)
	for _, c := range []struct {
		err    error
		status int
	}{{shared.ErrNotReady, 503}, {shared.ErrShuttingDown, 503}, {errors.New("a bug"), 500}} {
		v.eng.locked(func() { v.eng.submitErr = c.err })
		v.ask("POST", link.JobsPath, v.assignment(&shared.Job{Tag: "t"}), c.status, nil)
	}
	v.ask("POST", link.JobsPath, `{"tag":`, 400, nil)
	v.ask("GET", link.JobsPath, "", 405, nil)
	if n := v.eng.cancelled(); n != 0 {
		t.Errorf("%d cancels for jobs that never ran", n)
	}
}

func TestStateAndOffer(t *testing.T) {
	v := newEnv(t)
	want := link.State{Started: true, Loaded: true, ContextLimit: 8192, BlockTokens: 16, KVTokens: 21504, Slowdown: 1.25,
		Figures: shared.Figures{TokensGenerated: 77, KVBlocksUsed: 8, CacheBlocks: 5}}
	var first, second link.State
	v.ask("GET", link.StatePath, "", 200, &first)
	v.ask("GET", link.StatePath, "", 200, &second)
	if first.Boot == 0 || first.Boot != second.Boot || first.Uptime >= second.Uptime {
		t.Errorf("two answers of one process: boot %d and %d, uptime %d and %d", first.Boot, second.Boot, first.Uptime, second.Uptime)
	}
	want.Boot, want.Uptime = first.Boot, first.Uptime
	if first != want {
		t.Errorf("the state is %+v, want %+v", first, want)
	}
	keys := prefix.Keys("m", make([]uint32, 40), 16)
	body, err := json.Marshal(keys)
	if err != nil {
		t.Fatal(err)
	}
	var o link.Offer
	v.ask("POST", link.MatchPath, string(body), 200, &o)
	if o.HitBlocks != 2 || o.ContextLimit != 8192 || !reflect.DeepEqual(v.eng.keys, keys) {
		t.Errorf("the offer is %+v for the keys %v", o, v.eng.keys)
	}
	v.ask("POST", link.MatchPath, `null`, 200, &o) // a prompt without a full block
	v.ask("POST", link.MatchPath, `["00"]`, 400, nil)
}

func TestFlush(t *testing.T) {
	v := newEnv(t)
	var res link.Flushed
	v.ask("POST", link.FlushPath, "", 200, &res)
	if res.KVBlocksUsed != 9 {
		t.Errorf("%d blocks are held, want 9", res.KVBlocksUsed)
	}
	v.eng.locked(func() { v.eng.flushErr = context.DeadlineExceeded })
	v.ask("POST", link.FlushPath, "", 503, nil)
	v.eng.locked(func() { v.eng.started = false }) // nothing is on the device before the model is loaded
	v.ask("POST", link.FlushPath, "", 200, &res)
	if res.KVBlocksUsed != 0 || v.eng.flushes != 2 {
		t.Errorf("before the start: %d blocks, %d flushes of the engine", res.KVBlocksUsed, v.eng.flushes)
	}
}

// A line of a job is one line of text: the gateway and a person with curl can both read it.
func TestLinesAreLines(t *testing.T) {
	var b bytes.Buffer
	for _, l := range []link.Line{{}, {Index: 1, Token: 3, Text: "a\nb\u2028"}, {Leaving: true}} {
		if err := json.NewEncoder(&b).Encode(l); err != nil {
			t.Fatal(err)
		}
	}
	if want := "{}\n{\"i\":1,\"t\":3,\"x\":\"a\\nb\\u2028\"}\n{\"l\":true}\n"; b.String() != want {
		t.Errorf("%q, want %q", b.String(), want)
	}
}
