// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"halyard/router/internal/billing"
	"halyard/router/internal/config"
	"halyard/router/internal/metrics"
	"halyard/router/internal/route"
	"halyard/router/internal/simtok"
	"halyard/router/internal/tmpl"
)

const (
	v1         = "sim-7b-v1"
	v2         = "sim-7b-v2"
	streamBody = `{"model":"sim-7b","messages":[{"role":"user","content":"hello"}],"stream":true}`
)

// fakeEngine answers every request with the lines in answer.
type fakeEngine struct {
	*httptest.Server
	answer   atomic.Value
	requests atomic.Int64
}

const (
	complete = `{"kind":"start","prompt_tokens":5}
{"kind":"token","text":"a"}
{"kind":"token","text":"b"}
{"kind":"done","finish_reason":"length","completion_tokens":2}
`
	broken = `{"kind":"start","prompt_tokens":5}
{"kind":"token","text":"a"}
`
	refused = `{"kind":"error","status":409,"code":"release_unavailable","definite":true}`
	silent  = ""
)

func startEngine(t *testing.T, answer string) *fakeEngine {
	e := &fakeEngine{}
	e.answer.Store(answer)
	e.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		e.requests.Add(1)
		fmt.Fprint(w, e.answer.Load())
	}))
	t.Cleanup(e.Close)
	return e
}

// startLedger returns the address of a billing service and the events it has stored.
func startLedger(t *testing.T, status int) (string, chan billing.Usage) {
	events := make(chan billing.Usage, 16)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var event billing.Usage
		if err := json.NewDecoder(r.Body).Decode(&event); err == nil && status == http.StatusCreated {
			events <- event
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(server.Close)
	return server.URL, events
}

// startRouter starts a router on the state in dir with an engine for each release. Nothing stops an earlier one on the
// same state: for its successor it has crashed.
func startRouter(t *testing.T, dir, ledger string, engines map[string]*fakeEngine) *Server {
	t.Helper()
	t.Setenv("HALYARD_CATALOG", "../../../task/interfaces/release-catalog.json")
	catalog, err := tmpl.LoadCatalog()
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Tenants: []config.Tenant{{ID: "acme", APIKey: "secret"}}, Stable: v1, DataDir: dir,
		AffinityBlocks: 512, FirstByteTimeoutMS: 5000, MaxBodyBytes: 1 << 20}
	for _, release := range []string{v1, v2} {
		cfg.Replicas = append(cfg.Replicas, config.Replica{Name: release, URL: engines[release].URL})
	}
	pool, err := route.NewPool(cfg, catalog)
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(cfg, catalog, smallVocabulary(t), pool, route.NewDigestIndex(), metrics.New(), billing.New(ledger, "internal"))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// smallVocabulary merges pairs of bytes only, which is enough to render a prompt.
func smallVocabulary(t *testing.T) *simtok.Tokenizer {
	t.Helper()
	var merges bytes.Buffer
	merges.WriteString("#simtok v0\nvocab_size 32768\nn_special 16\n")
	for i := 0; i < 32768-272; i++ {
		fmt.Fprintf(&merges, "%d %d\n", 16+i/256, 16+i%256)
	}
	path := filepath.Join(t.TempDir(), "merges")
	if err := os.WriteFile(path, merges.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	tok, err := simtok.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

// setWeight starts or continues a rollout to v2.
func setWeight(t *testing.T, s *Server, weight int) {
	t.Helper()
	next := route.Routing{Revision: s.pool.Status().Revision + 1, Stable: v1, Canary: route.Canary{Release: v2, Weight: weight},
		Replicas: map[string]route.Placement{v1: {Release: v1, State: route.Active}, v2: {Release: v2, State: route.Active}}}
	if err := s.pool.Apply(next); err != nil {
		t.Fatal(err)
	}
}

func ask(s *Server, w http.ResponseWriter, key, session, body string) {
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer secret")
	r.Header.Set("Idempotency-Key", key)
	r.Header.Set("X-Halyard-Session", session)
	s.Handler().ServeHTTP(w, r)
}

func answer(s *Server, key, session, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	ask(s, w, key, session, body)
	return w
}

// received waits for n events and until the router has noted their answers.
func received(t *testing.T, s *Server, events chan billing.Usage, n int) map[string]billing.Usage {
	t.Helper()
	byKey := map[string]billing.Usage{}
	deadline := time.After(10 * time.Second)
	for i := 0; i < n; i++ {
		select {
		case event := <-events:
			byKey[fmt.Sprintf("%s/%d", event.UnitKey, event.Attempt)] = event
		case <-deadline:
			t.Fatalf("%d of %d usage events after 10 s", i, n)
		}
	}
	for {
		_, open := s.units.unfinished()
		if len(open) == 0 {
			return byKey
		}
		select {
		case <-time.After(10 * time.Millisecond):
		case <-deadline:
			t.Fatalf("%d answered events are still pending", len(open))
		}
	}
}

func TestRestartKeepsResponseSessionAndUsage(t *testing.T) {
	dir := t.TempDir()
	engines := map[string]*fakeEngine{v1: startEngine(t, complete), v2: startEngine(t, complete)}
	down, _ := startLedger(t, http.StatusServiceUnavailable)
	before := startRouter(t, dir, down, engines)
	setWeight(t, before, 100)
	original := answer(before, "k", "s", streamBody)
	if original.Code != http.StatusOK || !strings.HasSuffix(original.Body.String(), "data: [DONE]\n\n") {
		t.Fatalf("status %d: %s", original.Code, original.Body)
	}
	setWeight(t, before, 0)

	up, events := startLedger(t, http.StatusCreated)
	after := startRouter(t, dir, up, engines)
	again := answer(after, "k", "s", streamBody)
	if again.Header().Get("X-Halyard-Replay") != "true" || again.Body.String() != original.Body.String() {
		t.Fatalf("not a replay: %v %s", again.Header(), again.Body)
	}
	if n := engines[v2].requests.Load(); n != 1 {
		t.Fatalf("the replay cost %d requests", n-1)
	}
	for session, want := range map[string]string{"s": v2, "t": v1} {
		if got := answer(after, "k-"+session, session, streamBody).Header().Get("X-Halyard-Release"); got != want {
			t.Errorf("session %s is served by %s, want %s", session, got, want)
		}
	}
	usage := received(t, after, events, 3)
	if e := usage["k/1"]; e.Outcome != "completed" || e.Release != v2 || e.PromptTokens != 5 || e.CompletionTokens != 2 {
		t.Fatalf("usage of the first call: %+v", usage)
	}
}

func TestInterruptedStreamCanBeRepeated(t *testing.T) {
	dir := t.TempDir()
	engines := map[string]*fakeEngine{v1: startEngine(t, broken), v2: startEngine(t, refused)}
	up, events := startLedger(t, http.StatusCreated)
	s := startRouter(t, dir, up, engines)
	if body := answer(s, "k", "", streamBody).Body.String(); !strings.Contains(body, `"code":"upstream"`) || strings.Contains(body, "[DONE]") {
		t.Fatalf("a broken stream ends with %s", body)
	}
	received(t, s, events, 1)
	engines[v1].answer.Store(complete)
	s = startRouter(t, dir, up, engines)
	if again := answer(s, "k", "", streamBody); again.Header().Get("X-Halyard-Replay") != "" || !strings.Contains(again.Body.String(), "[DONE]") {
		t.Fatalf("the repeated request got %v %s", again.Header(), again.Body)
	}
	if usage := received(t, s, events, 1); usage["k/2"].Outcome != "completed" {
		t.Fatalf("usage of the second attempt: %+v", usage)
	}
}

// watcher runs a check just before the client sees a part of the response that contains mark.
type watcher struct {
	*httptest.ResponseRecorder
	mark  string
	check func()
}

func (w watcher) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte(w.mark)) {
		w.check()
	}
	return w.ResponseRecorder.Write(p)
}

func TestCrashDuringTheFirstStreamOfASession(t *testing.T) {
	dir := t.TempDir()
	engines := map[string]*fakeEngine{v1: startEngine(t, complete), v2: startEngine(t, complete)}
	down, _ := startLedger(t, http.StatusServiceUnavailable)
	s := startRouter(t, dir, down, engines)
	setWeight(t, s, 100)
	checked := false
	ask(s, watcher{httptest.NewRecorder(), `"role":"assistant"`, func() {
		checked = true
		after := startRouter(t, dir, down, engines)
		setWeight(t, after, 0)
		other := `{"model":"sim-7b","messages":[{"role":"user","content":"x"}]}`
		if w := answer(after, "k", "s", other); w.Code != http.StatusConflict {
			t.Errorf("another body under the key of the cut stream: status %d", w.Code)
		}
		for _, key := range []string{"next", "k"} {
			w := answer(after, key, "s", streamBody)
			if got := w.Header(); got.Get("X-Halyard-Release") != v2 || got.Get("X-Halyard-Replay") != "" {
				t.Errorf("key %s: status %d, headers %v", key, w.Code, got)
			}
		}
	}}, "k", "s", streamBody)
	if !checked {
		t.Fatal("the stream has no beginning")
	}
}

func TestEndFollowsTheRecord(t *testing.T) {
	dir := t.TempDir()
	engines := map[string]*fakeEngine{v1: startEngine(t, complete), v2: startEngine(t, refused)}
	down, _ := startLedger(t, http.StatusServiceUnavailable)
	s := startRouter(t, dir, down, engines)
	checked := false
	ask(s, watcher{httptest.NewRecorder(), "[DONE]", func() {
		checked = true
		stored := openStore(t, filepath.Join(dir, "units"), time.Now()).units[unitName("acme", "k")]
		if stored == nil || stored.Response == nil || len(stored.Sessions) != 1 || len(stored.Usage) != 1 {
			t.Errorf("the client sees the end of a response with the record %+v", stored)
		}
	}}, "k", "s", streamBody)
	if !checked {
		t.Fatal("the stream has no end")
	}
}

func TestOnlyDefiniteRefusalsAreRepeated(t *testing.T) {
	for name, tc := range map[string]struct {
		first    string // answer of the replica that is asked first
		status   int
		requests int64
	}{"refused": {refused, http.StatusOK, 2}, "silent": {silent, http.StatusBadGateway, 1}} {
		t.Run(name, func(t *testing.T) {
			engines := map[string]*fakeEngine{v1: startEngine(t, tc.first), v2: startEngine(t, tc.first)}
			down, _ := startLedger(t, http.StatusServiceUnavailable)
			s := startRouter(t, t.TempDir(), down, engines) // both replicas serve v1
			first := s.pool.Choose(v1, nil, s.digests, nil)
			for _, r := range s.pool.Replicas() {
				if r != first {
					engines[r.Name].answer.Store(complete)
				}
			}
			w := answer(s, "k", "", `{"model":"sim-7b","messages":[{"role":"user","content":"x"}]}`)
			if n := engines[v1].requests.Load() + engines[v2].requests.Load(); w.Code != tc.status || n != tc.requests {
				t.Fatalf("status %d after %d requests: %s", w.Code, n, w.Body)
			}
		})
	}
}

func TestSessionlessCutRetainsServingTupleAndFirstAdmission(t *testing.T) {
	dir := t.TempDir()
	engines := map[string]*fakeEngine{v1: startEngine(t, complete), v2: startEngine(t, complete)}
	up, events := startLedger(t, http.StatusCreated)
	before := startRouter(t, dir, up, engines)
	setWeight(t, before, 100)
	body := strings.Replace(streamBody, "sim-7b", "sim-7b:support", 1)
	start := time.Now().Add(-2 * time.Second)
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer secret")
	r.Header.Set("Idempotency-Key", "k")
	w := httptest.NewRecorder()
	// Stop immediately after the first event, before the interrupted usage event can be persisted.
	func() {
		defer func() {
			if err := recover(); err != http.ErrAbortHandler {
				t.Fatalf("stream did not begin: %v", err)
			}
		}()
		before.serveChat(watcher{w, `"content":"a"`, func() { panic(http.ErrAbortHandler) }}, r, &call{started: start})
	}()
	if !strings.Contains(w.Body.String(), `"role":"assistant"`) || w.Header().Get("X-Halyard-Release") != v2 {
		t.Fatalf("first response %v %s", w.Header(), w.Body)
	}
	after := startRouter(t, dir, up, engines)
	setWeight(t, after, 0)
	again := answer(after, "k", "", body)
	if again.Code != http.StatusOK || again.Header().Get("X-Halyard-Replay") != "" {
		t.Fatalf("retry did not execute: %d %v", again.Code, again.Header())
	}
	for _, header := range []string{"X-Halyard-Release", "X-Halyard-Adapter", "X-Halyard-Template"} {
		if got, want := again.Header().Get(header), w.Header().Get(header); got != want {
			t.Errorf("retry %s = %s, want %s", header, got, want)
		}
	}
	usage := received(t, after, events, 1)["k/2"]
	if usage.AdmittedMS != start.UnixMilli() {
		t.Errorf("admitted_ms = %d, want %d", usage.AdmittedMS, start.UnixMilli())
	}
	if got := answer(after, "other", "", body).Header().Get("X-Halyard-Release"); got != v1 {
		t.Errorf("fresh key got %s, want %s", got, v1)
	}
	received(t, after, events, 1)
}
