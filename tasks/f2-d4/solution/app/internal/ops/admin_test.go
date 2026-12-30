// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ops

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"f2ref/internal/shared"
)

// fakeReplicas stands for the fleet; a test controls what Flush and Figures do.
type fakeReplicas struct {
	started    atomic.Bool
	flush      func(ctx context.Context) (int, error)
	flushCalls atomic.Int32
	figures    func(ctx context.Context) (shared.Figures, bool)
}

func (f *fakeReplicas) Started() bool { return f.started.Load() }
func (f *fakeReplicas) BlockTokens() int {
	if f.started.Load() {
		return 16
	}
	return 0
}
func (f *fakeReplicas) Figures(ctx context.Context) (shared.Figures, bool) {
	if f.figures == nil {
		return shared.Figures{}, true
	}
	return f.figures(ctx)
}
func (f *fakeReplicas) Flush(ctx context.Context) (int, error) {
	f.flushCalls.Add(1)
	if f.flush == nil {
		return 0, nil
	}
	return f.flush(ctx)
}

var testClient = &http.Client{Timeout: 10 * time.Second}

type rig struct {
	t     *testing.T
	fleet *fakeReplicas
	m     *Metrics
	admin *Admin
	srv   *httptest.Server
	ready atomic.Bool
}

func newRig(t *testing.T) *rig {
	t.Helper()
	r := &rig{t: t, fleet: &fakeReplicas{}}
	r.m = NewMetrics(testParams(t))
	r.admin = NewAdmin(testParams(t), r.fleet, r.m, r.ready.Load, nil)
	r.srv = httptest.NewServer(r.admin.Handler())
	t.Cleanup(r.srv.Close)
	return r
}

func (r *rig) do(method, path string) (*http.Response, string) {
	r.t.Helper()
	req, err := http.NewRequest(method, r.srv.URL+path, nil)
	if err != nil {
		r.t.Fatal(err)
	}
	resp, err := testClient.Do(req) // with a timeout: a handler that never answers fails the test instead of hanging it
	if err != nil {
		r.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b)
}

// errorBody decodes an error object and checks that all four members are there.
func errorBody(t *testing.T, body string) (typ string, param, code any) {
	t.Helper()
	var v struct {
		Error map[string]any `json:"error"`
	}
	if err := json.Unmarshal([]byte(body), &v); err != nil {
		t.Fatalf("error body %q is not JSON: %v", body, err)
	}
	for _, k := range []string{"message", "type", "param", "code"} {
		if _, ok := v.Error[k]; !ok {
			t.Fatalf("error body %q lacks the member %q", body, k)
		}
	}
	typ, _ = v.Error["type"].(string)
	return typ, v.Error["param"], v.Error["code"]
}

func TestHealthz(t *testing.T) {
	r := newRig(t)
	for _, method := range []string{"GET", "HEAD"} {
		resp, body := r.do(method, "/healthz")
		if resp.StatusCode != 200 {
			t.Errorf("%s /healthz = %d, want 200", method, resp.StatusCode)
		}
		if method == "GET" && body != "ok\n" {
			t.Errorf("GET /healthz body %q", body)
		}
	}
	// it does not depend on readiness
	r.ready.Store(false)
	if resp, _ := r.do("GET", "/healthz"); resp.StatusCode != 200 {
		t.Errorf("/healthz while not ready = %d", resp.StatusCode)
	}
	resp, body := r.do("POST", "/healthz")
	if resp.StatusCode != 405 || resp.Header.Get("Allow") != "GET, HEAD" {
		t.Errorf("POST /healthz = %d, Allow %q; want 405, \"GET, HEAD\"", resp.StatusCode, resp.Header.Get("Allow"))
	}
	if typ, p, c := errorBody(t, body); typ != "invalid_request_error" || p != nil || c != nil {
		t.Errorf("405 error object: type %q param %v code %v", typ, p, c)
	}
}

func TestReadyzFollowsTheCallback(t *testing.T) {
	r := newRig(t)
	for i, want := range []int{503, 200, 503, 200} {
		r.ready.Store(want == 200)
		resp, _ := r.do("GET", "/readyz")
		if resp.StatusCode != want {
			t.Errorf("step %d: /readyz = %d, want %d", i, resp.StatusCode, want)
		}
	}
	if resp, _ := r.do("POST", "/readyz"); resp.StatusCode != 405 {
		t.Errorf("POST /readyz = %d, want 405", resp.StatusCode)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	r := newRig(t)
	resp, body := r.do("GET", "/metrics")
	if resp.StatusCode != 200 {
		t.Fatalf("GET /metrics = %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "text/plain; version=0.0.4; charset=utf-8" {
		t.Errorf("Content-Type %q", ct)
	}
	if d := diff(body, goldenFresh); d != "" {
		t.Errorf("the body of /metrics differs from the fresh exposition: %s", d)
	}
	r.m.Response("sim-7b-v1", 200)
	r.fleet.figures = func(ctx context.Context) (shared.Figures, bool) {
		if _, limited := ctx.Deadline(); !limited {
			t.Errorf("a replica that hangs would hold up the scrape for ever")
		}
		return shared.Figures{KVBlocksUsed: 12}, true
	}
	_, body = r.do("GET", "/metrics")
	for _, want := range []string{"llm_requests_total{model=\"sim-7b-v1\",code=\"200\"} 1\n", "llm_kv_blocks_used 12\n"} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics lacks %q", want)
		}
	}
	// the scrape itself is not a chat completion response
	if strings.Contains(body, "code=\"404\"") {
		t.Errorf("a request to /metrics was counted")
	}
	if resp, _ := r.do("POST", "/metrics"); resp.StatusCode != 405 {
		t.Errorf("POST /metrics = %d, want 405", resp.StatusCode)
	}
}

// The metrics of the gateway are there even when no replica answers.
func TestMetricsWithoutReplicas(t *testing.T) {
	r := newRig(t)
	r.fleet.figures = func(context.Context) (shared.Figures, bool) { return shared.Figures{TokensGenerated: 9}, false }
	if resp, body := r.do("GET", "/metrics"); resp.StatusCode != 200 || !strings.Contains(body, "llm_tokens_generated_total{model=\"sim-7b-v1\"} 9\n") {
		t.Errorf("GET /metrics = %d\n%s", resp.StatusCode, body)
	}
}

func TestKVView(t *testing.T) {
	r := newRig(t)
	r.fleet.figures = func(context.Context) (shared.Figures, bool) {
		return shared.Figures{CacheBlocks: 64, KVBlocksUsed: 70}, true
	}
	for started, want := range map[bool]string{
		false: `{"kv_blocks_used":70,"prefix_cache_blocks":64}`,
		true:  `{"block_tokens":16,"kv_blocks_used":70,"prefix_cache_blocks":64}`,
	} {
		r.fleet.started.Store(started)
		if resp, body := r.do("GET", "/admin/v1/kv"); resp.StatusCode != 200 || strings.TrimSpace(body) != want {
			t.Errorf("GET /admin/v1/kv = %d %q, want %s", resp.StatusCode, body, want)
		}
	}
	r.fleet.figures = func(context.Context) (shared.Figures, bool) { return shared.Figures{}, false }
	resp, body := r.do("GET", "/admin/v1/kv")
	if typ, _, _ := errorBody(t, body); resp.StatusCode != 503 || typ != "overloaded" {
		t.Errorf("GET /admin/v1/kv without a replica = %d %q, want a 503", resp.StatusCode, body)
	}
	if resp, _ := r.do("POST", "/admin/v1/kv"); resp.StatusCode != 405 || resp.Header.Get("Allow") != "GET" {
		t.Errorf("POST /admin/v1/kv = %d, Allow %q; want 405, GET", resp.StatusCode, resp.Header.Get("Allow"))
	}
}

func TestFlushNotStarted(t *testing.T) {
	r := newRig(t)
	resp, body := r.do("POST", "/admin/v1/kv/flush")
	if resp.StatusCode != 503 {
		t.Fatalf("flush before a replica has started = %d, want 503", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") != "1" {
		t.Errorf("Retry-After %q, want 1", resp.Header.Get("Retry-After"))
	}
	if typ, p, c := errorBody(t, body); typ != "overloaded" || p != nil || c != nil {
		t.Errorf("503 error object: type %q param %v code %v", typ, p, c)
	}
	if r.fleet.flushCalls.Load() != 0 {
		t.Errorf("the replicas were asked to flush before one had started")
	}
}

func TestFlushOK(t *testing.T) {
	r := newRig(t)
	r.fleet.started.Store(true)
	var deadline time.Time
	r.fleet.flush = func(ctx context.Context) (int, error) {
		deadline, _ = ctx.Deadline()
		return 7, nil
	}
	before := time.Now()
	resp, body := r.do("POST", "/admin/v1/kv/flush")
	if resp.StatusCode != 200 {
		t.Fatalf("flush = %d %s", resp.StatusCode, body)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type %q", ct)
	}
	var v map[string]any
	if err := json.Unmarshal([]byte(body), &v); err != nil || len(v) != 1 || v["kv_blocks_used"] != float64(7) {
		t.Errorf("flush body %q (%v): want {\"kv_blocks_used\": 7}", body, err)
	}
	// the replicas have 4.5 s: inside the 5000 ms of the card
	if d := deadline.Sub(before); d < 4400*time.Millisecond || d > 4600*time.Millisecond {
		t.Errorf("the flush context has a deadline %v ahead, want 4.5 s", d)
	}
	// 0 is a valid answer and must be written as a number, not left out
	r.fleet.flush = func(context.Context) (int, error) { return 0, nil }
	_, body = r.do("POST", "/admin/v1/kv/flush")
	if !strings.Contains(body, "\"kv_blocks_used\":0") {
		t.Errorf("flush body %q does not carry kv_blocks_used: 0", body)
	}
	if resp, _ := r.do("GET", "/admin/v1/kv/flush"); resp.StatusCode != 405 || resp.Header.Get("Allow") != "POST" {
		t.Errorf("GET on the flush path = %d, Allow %q; want 405, POST", resp.StatusCode, resp.Header.Get("Allow"))
	}
}

func TestFlushError(t *testing.T) {
	r := newRig(t)
	r.fleet.started.Store(true)
	r.fleet.flush = func(context.Context) (int, error) { return 0, shared.ErrShuttingDown }
	resp, body := r.do("POST", "/admin/v1/kv/flush")
	if resp.StatusCode != 503 {
		t.Fatalf("flush that fails = %d, want 503", resp.StatusCode)
	}
	if typ, _, _ := errorBody(t, body); typ != "overloaded" {
		t.Errorf("error type %q, want overloaded", typ)
	}
}

// Replicas that do not answer in time still get the client an answer: 503 at the timeout.
func TestFlushTimeout(t *testing.T) {
	r := newRig(t)
	r.admin.flushTimeout = 150 * time.Millisecond
	r.fleet.started.Store(true)
	r.fleet.flush = func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, ctx.Err() }
	t0 := time.Now()
	resp, _ := r.do("POST", "/admin/v1/kv/flush")
	if resp.StatusCode != 503 {
		t.Fatalf("flush that times out = %d, want 503", resp.StatusCode)
	}
	if d := time.Since(t0); d < 140*time.Millisecond || d > 2*time.Second {
		t.Errorf("answered after %v, want about 150 ms", d)
	}
}

// A client that gives up must not cancel the flush that the replicas are doing.
func TestFlushSurvivesClientDisconnect(t *testing.T) {
	r := newRig(t)
	r.fleet.started.Store(true)
	ctxErr := make(chan error, 1)
	r.fleet.flush = func(ctx context.Context) (int, error) {
		time.Sleep(300 * time.Millisecond)
		ctxErr <- ctx.Err()
		return 3, nil
	}
	c := &http.Client{Timeout: 50 * time.Millisecond}
	if _, err := c.Post(r.srv.URL+"/admin/v1/kv/flush", "application/json", nil); err == nil {
		t.Fatalf("the client was expected to time out")
	}
	select {
	case err := <-ctxErr:
		if err != nil {
			t.Errorf("the flush context was cancelled by the client's disconnect: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("the flush never finished")
	}
}

func TestFlushPathFromParams(t *testing.T) {
	p := testParams(t)
	q := *p
	q.Admin = p.Admin
	q.Admin.Prefix = "/ops/v9/"
	q.Errors = p.Errors
	q.Errors.Overloaded = "busy"
	replicas := &fakeReplicas{}
	a := NewAdmin(&q, replicas, NewMetrics(&q), func() bool { return true }, nil)
	srv := httptest.NewServer(a.Handler())
	defer srv.Close()
	post := func(path string) (int, string) {
		resp, err := http.Post(srv.URL+path, "application/json", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, body := post("/ops/v9/kv/flush"); code != 503 {
		t.Errorf("flush at the variant's path = %d (%s), want the 503 of replicas that have not started", code, body)
	} else if typ, _, _ := errorBody(t, body); typ != "busy" {
		t.Errorf("the 503 has the type %q, want the variant's \"busy\"", typ)
	}
	replicas.started.Store(true)
	if code, _ := post("/ops/v9/kv/flush"); code != 200 {
		t.Errorf("flush at the variant's path = %d, want 200", code)
	}
	if code, _ := post("/admin/v1/kv/flush"); code != 404 {
		t.Errorf("flush at the p000 path of a variant that moved it = %d, want 404", code)
	}
}

func TestOtherPaths(t *testing.T) {
	r := newRig(t)
	for _, path := range []string{"/", "/v1/chat/completions", "/admin/v1/stats", "/metrics/", "/healthz/x", "/readyz?x=1/y"} {
		resp, body := r.do("GET", path)
		want := 404
		if strings.HasPrefix(path, "/readyz") {
			want = 503 // a query string is not part of the path
		}
		if resp.StatusCode != want {
			t.Errorf("GET %s = %d, want %d", path, resp.StatusCode, want)
			continue
		}
		if want == 404 {
			if typ, p, c := errorBody(t, body); typ != "invalid_request_error" || p != nil || c != nil {
				t.Errorf("GET %s: error object type %q param %v code %v", path, typ, p, c)
			}
		}
	}
	// nothing the admin port answers is a chat completion response
	if strings.Contains(render(r.m, shared.Figures{}), "requests_total{") {
		t.Errorf("a request to the admin handler was counted")
	}
}

// 64 slow flushes do not keep /healthz, /readyz and /metrics from answering: every request has its own goroutine.
func TestAnswersWhileFlushesWait(t *testing.T) {
	r := newRig(t)
	r.ready.Store(true)
	r.fleet.started.Store(true)
	release := make(chan struct{})
	r.fleet.flush = func(context.Context) (int, error) { <-release; return 1, nil }
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.do("POST", "/admin/v1/kv/flush")
		}()
	}
	deadline := time.Now().Add(3 * time.Second)
	for r.fleet.flushCalls.Load() < 64 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := r.fleet.flushCalls.Load(); n < 64 {
		t.Fatalf("only %d of 64 flushes reached the replicas", n)
	}
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		t0 := time.Now()
		if resp, _ := r.do("GET", path); resp.StatusCode != 200 {
			t.Errorf("GET %s while flushes wait = %d", path, resp.StatusCode)
		}
		if d := time.Since(t0); d > time.Second {
			t.Errorf("GET %s took %v while flushes wait", path, d)
		}
	}
	close(release)
	wg.Wait()
}

func TestNilLoggerIsAccepted(t *testing.T) {
	r := newRig(t)
	r.fleet.started.Store(true)
	r.fleet.flush = func(context.Context) (int, error) { return 0, errors.New("boom") }
	if resp, _ := r.do("POST", "/admin/v1/kv/flush"); resp.StatusCode != 503 {
		t.Errorf("flush = %d", resp.StatusCode)
	}
}
