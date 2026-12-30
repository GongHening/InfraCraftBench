// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"f2ref/internal/api"
	"f2ref/internal/fleet"
	"f2ref/internal/prefix"
	"f2ref/internal/process"
	"f2ref/internal/shared"
	"f2ref/internal/tenant"
	"f2ref/internal/worker"
)

const (
	activeKey    = "sk-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	suspendedKey = "sk-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

type fakeTok struct{}

func (fakeTok) EncodeChat([]shared.Message) ([]uint32, error) {
	return []uint32{1, 5, 88, 121, 7, 6}, nil
}

func loadFake(string) (api.Tokenizer, error) { return fakeTok{}, nil }

// fakeEngine is the engine of a worker without a device: token n of every job has the text "n ", and one comes every pace.
type fakeEngine struct {
	pace   time.Duration
	loaded atomic.Bool
	jobs   atomic.Int64 // running now
}

func (e *fakeEngine) Submit(j *shared.Job) (*shared.Handle, error) {
	events := make(chan shared.Event, j.MaxTokens+1)
	e.jobs.Add(1)
	go func() {
		defer close(events)
		defer e.jobs.Add(-1)
		for n := len(j.Known) + 1; n <= j.MaxTokens; n++ {
			time.Sleep(e.pace)
			ev := shared.Event{Index: n, Token: uint32(1000 + n), Text: fmt.Sprintf("%d ", n)}
			if n == j.MaxTokens {
				ev.Final, ev.Finish = true, "length"
			}
			events <- ev
		}
	}()
	return &shared.Handle{Events: events}, nil
}

func (e *fakeEngine) Cancel(*shared.Handle)              {}
func (e *fakeEngine) Flush(context.Context) (int, error) { return 21, nil }
func (e *fakeEngine) Started() bool                      { return e.loaded.Load() }
func (e *fakeEngine) Loaded() bool                       { return e.loaded.Load() }
func (e *fakeEngine) ContextLimit() int                  { return 8192 }
func (e *fakeEngine) Idle() bool                         { return true }
func (e *fakeEngine) Close(context.Context) error        { return nil }
func (e *fakeEngine) Memory() (int, int)                 { return 16, 1344 }
func (e *fakeEngine) Match([]prefix.Key) int             { return 0 }
func (e *fakeEngine) CacheBlocks() int                   { return 5 }
func (e *fakeEngine) Slowdown() float64                  { return 1 }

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

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
	}
}

// ---- the gateway and two workers in one process ----

type deployment struct {
	t          *testing.T
	llm, admin string
	engines    [2]*fakeEngine
	sig        chan os.Signal
	exit       chan int
	log        *syncBuf
}

func setEnv(t *testing.T, workers []fleet.Worker) {
	t.Helper()
	for name, value := range map[string]any{
		"F2REF_WORKERS": workers,
		"F2REF_TENANTS": []tenant.Tenant{{ID: "acme", Status: "active", APIKey: activeKey}, {ID: "paused", Status: "suspended", APIKey: suspendedKey}},
	} {
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv(name, string(raw))
	}
}

var testLimits = process.Limits{Poll: 10 * time.Millisecond, Drain: 10 * time.Second, Close: time.Second, HTTPClose: time.Second, ReadHeader: time.Second}

func deploy(t *testing.T) *deployment {
	t.Helper()
	d := &deployment{t: t, llm: freeAddr(t), admin: freeAddr(t), sig: make(chan os.Signal, 1), exit: make(chan int, 1), log: &syncBuf{}}
	var workers []fleet.Worker
	for i := range d.engines {
		d.engines[i] = &fakeEngine{pace: 20 * time.Millisecond}
		s := worker.New(worker.Config{Engine: d.engines[i], Figures: func() shared.Figures { return shared.Figures{TokensGenerated: 100} }})
		ts := httptest.NewServer(s.Handler())
		t.Cleanup(ts.Close)
		t.Cleanup(ts.CloseClientConnections)
		workers = append(workers, fleet.Worker{Node: fmt.Sprintf("n%d", i+1), Addr: ts.Listener.Addr().String()})
	}
	setEnv(t, workers)
	go func() {
		d.exit <- run([]string{"--listen", d.llm, "--admin-listen", d.admin, "--model-id", "sim-7b-v1"}, d.sig, loadFake, testLimits, d.log)
	}()
	waitFor(t, "/healthz", func() bool { return d.get("/healthz") == "200 ok\n" })
	return d
}

func (d *deployment) load() {
	d.t.Helper()
	for _, e := range d.engines {
		e.loaded.Store(true)
	}
	waitFor(d.t, "/readyz", func() bool { return d.get("/readyz") == "200 ready\n" })
}

func (d *deployment) do(method, addr, path, key, body string) string {
	req, err := http.NewRequest(method, "http://"+addr+path, strings.NewReader(body))
	if err != nil {
		return err.Error()
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	client := &http.Client{Timeout: 20 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Do(req)
	if err != nil {
		return err.Error()
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return err.Error()
	}
	return fmt.Sprintf("%d %s", resp.StatusCode, b)
}

func (d *deployment) get(path string) string { return d.do("GET", d.admin, path, "", "") }

func (d *deployment) chat(key string, maxTokens int) string {
	return d.do("POST", d.llm, "/v1/chat/completions", key,
		fmt.Sprintf(`{"model":"sim-7b-v1","messages":[{"role":"user","content":"Hi"}],"max_tokens":%d}`, maxTokens))
}

func (d *deployment) checkExit() {
	d.t.Helper()
	select {
	case code := <-d.exit:
		if code != 0 {
			d.t.Fatalf("exit code %d; the log:\n%s", code, d.log)
		}
	case <-time.After(15 * time.Second):
		d.t.Fatalf("the gateway does not end; its log:\n%s", d.log)
	}
}

// ---- tests ----

func TestRequestsReachTheWorkers(t *testing.T) {
	d := deploy(t)
	if got := d.get("/readyz"); !strings.HasPrefix(got, "503 ") {
		t.Errorf("/readyz before a model is loaded: %s", got)
	}
	if got := d.chat(activeKey, 4); !strings.HasPrefix(got, "503 ") {
		t.Errorf("a request before a model is loaded: %s", got)
	}
	d.engines[0].loaded.Store(true)
	waitFor(t, "a request to succeed", func() bool { return strings.HasPrefix(d.chat(activeKey, 1), "200 ") })
	if got := d.get("/readyz"); !strings.HasPrefix(got, "503 ") {
		t.Errorf("/readyz with one of two workers loaded: %s", got)
	}
	d.load()
	if got := d.chat(activeKey, 4); !strings.HasPrefix(got, "200 ") || !strings.Contains(got, `"content":"1 2 3 4 "`) {
		t.Errorf("a request: %s", got)
	}
	if got := d.chat("", 4); !strings.HasPrefix(got, "401 ") {
		t.Errorf("without a key: %s", got)
	}
	if got := d.chat(suspendedKey, 4); !strings.HasPrefix(got, "403 ") {
		t.Errorf("with the key of a suspended tenant: %s", got)
	}
	if got := d.get("/metrics"); !strings.Contains(got, `llm_tokens_generated_total{model="sim-7b-v1"} 200`) || !strings.Contains(got, `llm_requests_total{model="sim-7b-v1",code="200"}`) {
		t.Errorf("/metrics: %s", got)
	}
	if got := d.get("/admin/v1/kv"); !strings.Contains(got, `"prefix_cache_blocks":10`) {
		t.Errorf("the KV view: %s", got)
	}
	if got := d.do("POST", d.admin, "/admin/v1/kv/flush", "", ""); !strings.Contains(got, `"kv_blocks_used":42`) {
		t.Errorf("the flush: %s", got)
	}
	d.sig <- syscall.SIGINT
	d.checkExit()
	for _, key := range []string{activeKey, suspendedKey} {
		if strings.Contains(d.log.String(), key) {
			t.Error("the log has an API key")
		}
	}
}

// The requests that are in flight at the signal are served to their end, new ones are refused, and /readyz says so.
func TestSigterm(t *testing.T) {
	d := deploy(t)
	d.load()
	results := make(chan string, 4)
	for range 4 {
		go func() { results <- d.chat(activeKey, 60) }() // 1.2 s
	}
	running := func() int64 { return d.engines[0].jobs.Load() + d.engines[1].jobs.Load() }
	waitFor(t, "four jobs", func() bool { return running() == 4 })
	d.sig <- syscall.SIGTERM
	waitFor(t, "/readyz to say 503", func() bool { return strings.HasPrefix(d.get("/readyz"), "503 ") })
	if got := d.chat(activeKey, 4); !strings.HasPrefix(got, "503 ") {
		t.Errorf("a request after the signal: %s", got)
	}
	if running() == 0 {
		t.Error("no request was left when the new one was refused")
	}
	for range 4 {
		if got := <-results; !strings.HasPrefix(got, "200 ") || !strings.Contains(got, `59 60 "`) {
			t.Errorf("a request in flight at the signal: %s", got)
		}
	}
	d.checkExit()
}

func TestParseOptions(t *testing.T) {
	good := []string{"--listen", "10.0.0.1:8000", "--admin-listen", "10.0.0.1:8001", "--model-id", "m"}
	var out bytes.Buffer
	o, err := parseOptions(append(good, "--log-level", "debug", "--vocab", "/v"), &out)
	if err != nil || o.listen != "10.0.0.1:8000" || o.adminListen != "10.0.0.1:8001" || o.modelID != "m" || o.vocab != "/v" || o.logLevel.String() != "DEBUG" {
		t.Errorf("%+v, %v: %s", o, err, &out)
	}
	if o, err = parseOptions(good, &out); err != nil || o.vocab == "" || o.logLevel.String() != "INFO" {
		t.Errorf("defaults: %+v, %v: %s", o, err, &out)
	}
	for _, args := range [][]string{good[2:], good[:4], append(good[:2:2], good[4:]...), append(good, "more"), append(good, "--more"),
		append(good, "--log-level", "loud")} {
		out.Reset()
		if _, err := parseOptions(args, &out); err == nil || out.Len() == 0 {
			t.Errorf("%q: error %v, message %q", args, err, &out)
		}
	}
	if _, err := parseOptions([]string{"-h"}, &out); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("-h: %v", err)
	}
	for arg, want := range map[string]int{"-h": 0, "--more": 2} {
		if code := run([]string{arg}, nil, loadFake, testLimits, io.Discard); code != want {
			t.Errorf("%s: exit code %d, want %d", arg, code, want)
		}
	}
}

func TestAGatewayThatCannotStart(t *testing.T) {
	workers := []fleet.Worker{{Node: "n1", Addr: "127.0.0.1:1"}}
	for _, c := range []struct {
		name string
		args []string // instead of the good ones
		env  map[string]string
		load func(string) (api.Tokenizer, error)
		want string // in the log
	}{
		{name: "another model", args: []string{"--model-id", "sim-1b-v1"}, want: "sim-1b-v1"},
		{name: "a reserved port", args: []string{"--listen", "127.0.0.1:7070"}, want: "reserved"},
		{name: "a reserved admin port", args: []string{"--admin-listen", "127.0.0.1:9464"}, want: "reserved"},
		{name: "no workers", env: map[string]string{"F2REF_WORKERS": ""}, want: "F2REF_WORKERS"},
		{name: "an empty list of workers", env: map[string]string{"F2REF_WORKERS": "[]"}, want: "no workers"},
		{name: "tenants that are not a list", env: map[string]string{"F2REF_TENANTS": `{"key":"` + activeKey}, want: "F2REF_TENANTS"},
		{name: "an unknown status", env: map[string]string{"F2REF_TENANTS": `[{"id":"a","status":"gone","api_key":"` + activeKey + `"}]`}, want: "gone"},
		{name: "no vocabulary", load: func(string) (api.Tokenizer, error) { return nil, errors.New("no such file") }, want: "no such file"},
	} {
		t.Run(c.name, func(t *testing.T) {
			setEnv(t, workers)
			for name, value := range c.env {
				t.Setenv(name, value)
			}
			if c.load == nil {
				c.load = loadFake
			}
			var log syncBuf
			args := append([]string{"--listen", "127.0.0.1:0", "--admin-listen", "127.0.0.1:0", "--model-id", "sim-7b-v1"}, c.args...)
			if code := run(args, make(chan os.Signal), c.load, testLimits, &log); code != 1 {
				t.Errorf("exit code %d, want 1", code)
			}
			if got := log.String(); !strings.Contains(got, c.want) || strings.Contains(got, activeKey) || strings.Contains(got, `"listening"`) {
				t.Errorf("the log: %s", got)
			}
		})
	}
}
