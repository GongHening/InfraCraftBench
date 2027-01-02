// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"f2ref/internal/params"
	"f2ref/internal/shared"
)

// ---------------------------------------------------------------------------------------------------------------- fakes

type fakeTok struct{}

func (fakeTok) EncodeChat([]shared.Message) ([]uint32, error) {
	return []uint32{1, 5, 88, 121, 7, 6}, nil
}
func (fakeTok) Fingerprint() uint64  { return 0x819c0d4ed7d64999 }
func (fakeTok) TokenBytes() [][]byte { return nil }

// fakeEng stands for the engine: Start returns at once and the model "loads" after startDelay.
type fakeEng struct {
	startDelay  time.Duration
	closeHangs  bool // Close waits for its context, like an engine that is stuck in LoadModel
	api         *fakeAPI
	started     atomic.Bool
	loaded      atomic.Bool
	startCalls  atomic.Int32
	closeCalls  atomic.Int32
	closedAt    atomic.Int64 // unix nanoseconds
	inFlightAtC atomic.Int64 // what the API counted when Close was called
}

func (e *fakeEng) Start() {
	e.startCalls.Add(1)
	go func() {
		time.Sleep(e.startDelay)
		e.started.Store(true)
		e.loaded.Store(true)
	}()
}
func (e *fakeEng) Submit(*shared.Job) (*shared.Handle, error) { return nil, shared.ErrNotReady }
func (e *fakeEng) Cancel(*shared.Handle)                      {}
func (e *fakeEng) Flush(context.Context) (int, error)         { return 42, nil }
func (e *fakeEng) Started() bool                              { return e.started.Load() }
func (e *fakeEng) Loaded() bool                               { return e.loaded.Load() }
func (e *fakeEng) ContextLimit() int                          { return 8192 }
func (e *fakeEng) Idle() bool                                 { return true }
func (e *fakeEng) Close(ctx context.Context) error {
	e.closeCalls.Add(1)
	e.closedAt.Store(time.Now().UnixNano())
	if e.api != nil {
		e.inFlightAtC.Store(int64(e.api.InFlight()))
	}
	if e.closeHangs {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

// fakeAPI stands for the API: a chat request takes hold to answer; after BeginShutdown a new one gets a 503, as in the real server.
type fakeAPI struct {
	hold     time.Duration
	shutting atomic.Bool
	inflight atomic.Int64
	done     atomic.Int64
	lastDone atomic.Int64 // unix nanoseconds of the last answered request
}

func (a *fakeAPI) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/_inflight" { // for the tests that drive a helper process
			fmt.Fprint(w, a.inflight.Load())
			return
		}
		if r.URL.Path != chatPath || r.Method != http.MethodPost {
			http.Error(w, "not the chat path", http.StatusNotFound)
			return
		}
		if a.shutting.Load() {
			w.Header().Set("Retry-After", "1")
			http.Error(w, `{"error":{"message":"shutting down","type":"overloaded","param":null,"code":null}}`, http.StatusServiceUnavailable)
			return
		}
		a.inflight.Add(1)
		defer a.inflight.Add(-1)
		time.Sleep(a.hold)
		io.WriteString(w, "done")
		a.done.Add(1)
		a.lastDone.Store(time.Now().UnixNano())
	})
}
func (a *fakeAPI) BeginShutdown()     { a.shutting.Store(true) }
func (a *fakeAPI) ShuttingDown() bool { return a.shutting.Load() }
func (a *fakeAPI) InFlight() int      { return int(a.inflight.Load()) }

func fakeDeps(e *fakeEng, a *fakeAPI) deps {
	e.api = a
	return deps{
		loadTokenizer: func(string) (tokenizer, error) { return fakeTok{}, nil },
		newEngine: func(*options, limits, tokenizer, shared.EngineObserver, *slog.Logger) (startable, error) {
			return e, nil
		},
		newAPI: func(_ *params.Params, _ tokenizer, _ shared.Engine, _ shared.RequestObserver, _ *slog.Logger) chatAPI {
			return a
		},
	}
}

// testLimits are the time constants of the process, shortened.
var testLimits = limits{
	idlePoll:    10 * time.Millisecond,
	drainPoll:   10 * time.Millisecond,
	drainMax:    3 * time.Second,
	engineClose: 300 * time.Millisecond,
	httpClose:   300 * time.Millisecond,
	readHeader:  time.Second,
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

func freeAddr(t testing.TB) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func baseArgs(listen, admin string) []string {
	return []string{"--listen", listen, "--admin-listen", admin, "--device-socket", "/nonexistent/dev.sock",
		"--model-id", "sim-7b-v1", "--model-path", "/models/sim-7b-v1", "--vocab", "/nonexistent/merges"}
}

type proc struct {
	sig  chan os.Signal
	done chan int
	log  *syncBuf
}

func startRun(t *testing.T, args []string, d deps, lim limits) *proc {
	t.Helper()
	p := &proc{sig: make(chan os.Signal, 1), done: make(chan int, 1), log: &syncBuf{}}
	go func() { p.done <- run(args, p.sig, d, lim, p.log) }()
	return p
}

func (p *proc) wait(t *testing.T, within time.Duration) int {
	t.Helper()
	select {
	case code := <-p.done:
		return code
	case <-time.After(within):
		t.Fatalf("run did not return within %v; log:\n%s", within, p.log.String())
		return -1
	}
}

func httpStatus(addr, method, path string) (int, string) {
	req, _ := http.NewRequest(method, "http://"+addr+path, nil)
	c := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := c.Do(req)
	if err != nil {
		return -1, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func waitFor(t testing.TB, what string, within time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func tcpRefused(addr string) bool {
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err == nil {
		c.Close()
		return false
	}
	return true
}

// logLines parses the log: every line must be a JSON object with the members of the card.
func logLines(t *testing.T, s string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(s), "\n") {
		if l == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("log line %q is not JSON: %v", l, err)
		}
		for _, k := range []string{"ts", "level", "service", "node", "msg"} {
			if _, ok := m[k]; !ok {
				t.Fatalf("log line %q lacks %q", l, k)
			}
		}
		out = append(out, m)
	}
	return out
}

func hasMsg(lines []map[string]any, msg string) bool {
	for _, m := range lines {
		if m["msg"] == msg {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------------------------------------------- options

func TestParseOptionsDefaults(t *testing.T) {
	var out bytes.Buffer
	o, err := parseOptions([]string{"--listen", "10.0.0.1:8000", "--admin-listen", "10.0.0.1:8001", "--device-socket", "/run/idd/simaccel-0.sock",
		"--model-id", "sim-7b-v1", "--model-path", "/models/sim-7b-v1"}, &out)
	if err != nil {
		t.Fatalf("parseOptions: %v\n%s", err, out.String())
	}
	if o.prefillChunk != 2048 || o.reserveCap != 0 || o.formWindow != 5*time.Millisecond || o.logLevel != slog.LevelInfo {
		t.Errorf("defaults: chunk %d, reserve %d, window %v, level %v; want 2048, 0, 5ms, info", o.prefillChunk, o.reserveCap, o.formWindow, o.logLevel)
	}
	if o.vocab == "" {
		t.Errorf("no default vocabulary path")
	}
	if o.listen != "10.0.0.1:8000" || o.adminListen != "10.0.0.1:8001" || o.deviceSocket != "/run/idd/simaccel-0.sock" || o.modelPath != "/models/sim-7b-v1" {
		t.Errorf("options %+v", o)
	}
	o, err = parseOptions(append(baseArgs("a:1", "b:2"), "--prefill-chunk", "512", "--reserve-cap", "100", "--form-window", "0s", "--log-level", "debug"), &out)
	if err != nil || o.prefillChunk != 512 || o.reserveCap != 100 || o.formWindow != 0 || o.logLevel != slog.LevelDebug || o.vocab != "/nonexistent/merges" {
		t.Errorf("explicit options: %+v, %v", o, err)
	}
}

func TestParseOptionsErrors(t *testing.T) {
	good := baseArgs("a:1", "b:2")
	without := func(flagName string) []string {
		var out []string
		for i := 0; i < len(good); i++ {
			if good[i] == flagName {
				i++
				continue
			}
			out = append(out, good[i])
		}
		return out
	}
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"no listen", without("--listen"), "--listen is required"},
		{"no admin", without("--admin-listen"), "--admin-listen is required"},
		{"no socket", without("--device-socket"), "--device-socket is required"},
		{"no model id", without("--model-id"), "--model-id is required"},
		{"no model path", without("--model-path"), "--model-path is required"},
		{"chunk 0", append(append([]string{}, good...), "--prefill-chunk", "0"), "--prefill-chunk"},
		{"chunk too big", append(append([]string{}, good...), "--prefill-chunk", "8193"), "--prefill-chunk"},
		{"negative reserve", append(append([]string{}, good...), "--reserve-cap", "-1"), "--reserve-cap"},
		{"negative window", append(append([]string{}, good...), "--form-window", "-1ms"), "--form-window"},
		{"bad level", append(append([]string{}, good...), "--log-level", "loud"), "--log-level"},
		{"positional", append(append([]string{}, good...), "extra"), "unexpected argument"},
		{"unknown flag", append(append([]string{}, good...), "--bogus"), "bogus"},
	} {
		var out bytes.Buffer
		if _, err := parseOptions(tc.args, &out); err == nil {
			t.Errorf("%s: no error", tc.name)
		} else if !strings.Contains(out.String(), tc.want) {
			t.Errorf("%s: the message does not contain %q:\n%s", tc.name, tc.want, out.String())
		}
	}
	var out bytes.Buffer
	if _, err := parseOptions([]string{"-h"}, &out); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("-h: %v, want flag.ErrHelp", err)
	}
	if code := run([]string{"--bogus"}, make(chan os.Signal), deps{}, testLimits, &out); code != 2 {
		t.Errorf("run with a bad command line = %d, want 2", code)
	}
	if code := run([]string{"-h"}, make(chan os.Signal), deps{}, testLimits, &out); code != 0 {
		t.Errorf("run -h = %d, want 0", code)
	}
}

func TestCheckPort(t *testing.T) {
	reserved := []int{7070, 7071, 9464}
	for addr, ok := range map[string]bool{"10.77.0.11:8000": true, "127.0.0.1:0": true, "0.0.0.0:8001": true, "[::1]:8000": true,
		"10.77.0.11:7070": false, "10.77.0.11:7071": false, ":9464": false, "10.0.0.1": false, "10.0.0.1:x": false, "10.0.0.1:70000": false} {
		if err := checkPort(addr, reserved); (err == nil) != ok {
			t.Errorf("checkPort(%q) = %v, want ok=%v", addr, err, ok)
		}
	}
}

func TestSharedHandler(t *testing.T) {
	var got []string
	h := sharedHandler(chatPath,
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { got = append(got, "api "+r.Method+" "+r.URL.Path) }),
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { got = append(got, "admin "+r.Method+" "+r.URL.Path) }))
	for _, c := range []struct{ method, target string }{{"POST", chatPath}, {"GET", chatPath}, {"GET", "/readyz"}, {"POST", "/admin/v1/kv/flush"},
		{"GET", "/metrics"}, {"POST", chatPath + "/"}, {"POST", chatPath + "?x=1"}} {
		req, _ := http.NewRequest(c.method, "http://x"+c.target, nil)
		h.ServeHTTP(httptestRecorder{}, req)
	}
	want := []string{"api POST " + chatPath, "api GET " + chatPath, "admin GET /readyz", "admin POST /admin/v1/kv/flush", "admin GET /metrics",
		"admin POST " + chatPath + "/", "api POST " + chatPath}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("routing:\n got %v\nwant %v", got, want)
	}
}

type httptestRecorder struct{}

func (httptestRecorder) Header() http.Header         { return http.Header{} }
func (httptestRecorder) Write(b []byte) (int, error) { return len(b), nil }
func (httptestRecorder) WriteHeader(int)             {}

// main starts with the registration of the signals: a SIGTERM that arrives during start-up is kept, not fatal.
func TestMainRegistersSignalsFirst(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "main.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var body []ast.Stmt
	for _, d := range f.Decls {
		if fn, ok := d.(*ast.FuncDecl); ok && fn.Name.Name == "main" {
			body = fn.Body.List
		}
	}
	if len(body) < 3 {
		t.Fatalf("func main has %d statements", len(body))
	}
	src, _ := os.ReadFile("main.go")
	text := func(n ast.Node) string {
		return string(src[fset.Position(n.Pos()).Offset:fset.Position(n.End()).Offset])
	}
	if got := text(body[0]); got != "sigCh := make(chan os.Signal, 1)" {
		t.Errorf("the first statement of main is %q", got)
	}
	if got := text(body[1]); !strings.HasPrefix(got, "signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)") {
		t.Errorf("the second statement of main is %q", got)
	}
}

// ---------------------------------------------------------------------------------------------------------------- failures at start

func TestRunRefusesAWrongModel(t *testing.T) {
	llm, adm := freeAddr(t), freeAddr(t)
	args := append(baseArgs(llm, adm)[:6:6], "--model-id", "sim-1b-v1", "--model-path", "/m")
	p := startRun(t, args, fakeDeps(&fakeEng{}, &fakeAPI{}), testLimits)
	if code := p.wait(t, 5*time.Second); code != 1 {
		t.Fatalf("exit code %d, want 1", code)
	}
	if !strings.Contains(p.log.String(), "model") || !tcpRefused(llm) || !tcpRefused(adm) {
		t.Errorf("log %q; listeners should not be open", p.log.String())
	}
}

func TestRunRefusesReservedPorts(t *testing.T) {
	for _, port := range []string{"7070", "7071", "9464"} {
		args := baseArgs("127.0.0.1:"+port, freeAddr(t))
		if code := startRun(t, args, fakeDeps(&fakeEng{}, &fakeAPI{}), testLimits).wait(t, 5*time.Second); code != 1 {
			t.Errorf("--listen on port %s: exit code %d, want 1", port, code)
		}
		args = baseArgs(freeAddr(t), "127.0.0.1:"+port)
		if code := startRun(t, args, fakeDeps(&fakeEng{}, &fakeAPI{}), testLimits).wait(t, 5*time.Second); code != 1 {
			t.Errorf("--admin-listen on port %s: exit code %d, want 1", port, code)
		}
	}
}

func TestRunFailsWhenAPortIsTaken(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	free := freeAddr(t)
	// the admin port is taken: the llm listener that was opened first must be closed again
	if code := startRun(t, baseArgs(free, taken.Addr().String()), fakeDeps(&fakeEng{}, &fakeAPI{}), testLimits).wait(t, 5*time.Second); code != 1 {
		t.Errorf("exit code %d, want 1", code)
	}
	if !tcpRefused(free) {
		t.Errorf("the llm listener is still open after the failure")
	}
	if code := startRun(t, baseArgs(taken.Addr().String(), freeAddr(t)), fakeDeps(&fakeEng{}, &fakeAPI{}), testLimits).wait(t, 5*time.Second); code != 1 {
		t.Errorf("exit code %d, want 1 when the llm port is taken", code)
	}
}

func TestRunFailsWhenTheTokenizerOrTheEngineCannotBeCreated(t *testing.T) {
	d := fakeDeps(&fakeEng{}, &fakeAPI{})
	d.loadTokenizer = func(string) (tokenizer, error) { return nil, errors.New("no merges") }
	p := startRun(t, baseArgs(freeAddr(t), freeAddr(t)), d, testLimits)
	if code := p.wait(t, 5*time.Second); code != 1 || !strings.Contains(p.log.String(), "no merges") {
		t.Errorf("tokenizer failure: exit %d, log %q", code, p.log.String())
	}
	d = fakeDeps(&fakeEng{}, &fakeAPI{})
	d.newEngine = func(*options, limits, tokenizer, shared.EngineObserver, *slog.Logger) (startable, error) {
		return nil, errors.New("no device")
	}
	p = startRun(t, baseArgs(freeAddr(t), freeAddr(t)), d, testLimits)
	if code := p.wait(t, 5*time.Second); code != 1 || !strings.Contains(p.log.String(), "no device") {
		t.Errorf("engine failure: exit %d, log %q", code, p.log.String())
	}
}

// ---------------------------------------------------------------------------------------------------------------- the drain

func chat(addr string) (int, string) {
	return httpStatus(addr, "POST", chatPath)
}

// The graceful-shutdown drill on fakes: readiness follows the engine, a SIGTERM makes /readyz and the chat path say 503 at once, the requests
// in flight finish, the engine is closed only after them, both listeners close, the exit code is 0.
func TestSigtermDrain(t *testing.T) {
	llm, adm := freeAddr(t), freeAddr(t)
	api := &fakeAPI{hold: 700 * time.Millisecond}
	eng := &fakeEng{startDelay: 300 * time.Millisecond}
	p := startRun(t, baseArgs(llm, adm), fakeDeps(eng, api), testLimits)
	waitFor(t, "the listeners", 3*time.Second, func() bool { return !tcpRefused(llm) && !tcpRefused(adm) })
	if code, _ := httpStatus(adm, "GET", "/readyz"); code != 503 {
		t.Errorf("/readyz while the model loads = %d, want 503", code)
	}
	if code, _ := httpStatus(adm, "GET", "/healthz"); code != 200 {
		t.Errorf("/healthz = %d, want 200", code)
	}
	waitFor(t, "/readyz 200", 3*time.Second, func() bool { c, _ := httpStatus(adm, "GET", "/readyz"); return c == 200 })
	if code, body := httpStatus(adm, "POST", "/admin/v1/kv/flush"); code != 200 || !strings.Contains(body, `"kv_blocks_used":42`) {
		t.Errorf("flush = %d %q", code, body)
	}
	if code, body := httpStatus(adm, "GET", "/metrics"); code != 200 || !strings.Contains(body, "llm_queue_depth 0") {
		t.Errorf("/metrics = %d %q", code, body)
	}

	// four requests in flight when the signal comes
	type result struct {
		code int
		body string
	}
	results := make(chan result, 4)
	for i := 0; i < 4; i++ {
		go func() { c, b := chat(llm); results <- result{c, b} }()
	}
	waitFor(t, "four requests in flight", 3*time.Second, func() bool { return api.InFlight() == 4 })
	tSig := time.Now()
	p.sig <- syscall.SIGTERM

	waitFor(t, "/readyz 503 after SIGTERM", 400*time.Millisecond, func() bool { c, _ := httpStatus(adm, "GET", "/readyz"); return c == 503 })
	if d := time.Since(tSig); d > 400*time.Millisecond {
		t.Errorf("/readyz kept answering 200 for %v after SIGTERM", d)
	}
	if code, _ := chat(llm); code != 503 {
		t.Errorf("a chat request after SIGTERM = %d, want 503", code)
	}
	if code, _ := httpStatus(adm, "GET", "/healthz"); code != 200 {
		t.Errorf("/healthz during the drain = %d, want 200", code)
	}
	if eng.closeCalls.Load() != 0 {
		t.Errorf("the engine was closed while requests were in flight")
	}
	for i := 0; i < 4; i++ {
		r := <-results
		if r.code != 200 || r.body != "done" {
			t.Errorf("request in flight at SIGTERM: %d %q, want 200 done", r.code, r.body)
		}
	}
	if code := p.wait(t, 5*time.Second); code != 0 {
		t.Fatalf("exit code %d, want 0; log:\n%s", code, p.log.String())
	}
	if eng.closeCalls.Load() != 1 || eng.inFlightAtC.Load() != 0 {
		t.Errorf("Close called %d times, with %d requests in flight; want once, with none", eng.closeCalls.Load(), eng.inFlightAtC.Load())
	}
	if eng.closedAt.Load() < api.lastDone.Load() {
		t.Errorf("the engine was closed before the last request was answered")
	}
	if !tcpRefused(llm) || !tcpRefused(adm) {
		t.Errorf("a listener is still open after the exit")
	}
	lines := logLines(t, p.log.String())
	for _, msg := range []string{"listening", "signal received; draining", "drained", "exit"} {
		if !hasMsg(lines, msg) {
			t.Errorf("no log line %q", msg)
		}
	}
	if eng.startCalls.Load() != 1 {
		t.Errorf("the engine was started %d times", eng.startCalls.Load())
	}
}

// One listener for all three services (the addresses are the same).
func TestSigtermDrainOneListener(t *testing.T) {
	addr := freeAddr(t)
	api := &fakeAPI{hold: 400 * time.Millisecond}
	eng := &fakeEng{}
	p := startRun(t, baseArgs(addr, addr), fakeDeps(eng, api), testLimits)
	waitFor(t, "/readyz 200", 3*time.Second, func() bool { c, _ := httpStatus(addr, "GET", "/readyz"); return c == 200 })
	if code, _ := httpStatus(addr, "GET", "/metrics"); code != 200 {
		t.Errorf("/metrics on the shared listener = %d", code)
	}
	if code, _ := httpStatus(addr, "GET", "/healthz"); code != 200 {
		t.Errorf("/healthz on the shared listener = %d", code)
	}
	if code, body := httpStatus(addr, "GET", "/v1/models"); code != 404 || !strings.Contains(body, `"error"`) {
		t.Errorf("an unknown path on the shared listener = %d %q, want a 404 error object", code, body)
	}
	got := make(chan int, 1)
	go func() { c, _ := chat(addr); got <- c }()
	waitFor(t, "a request in flight", 3*time.Second, func() bool { return api.InFlight() == 1 })
	p.sig <- syscall.SIGINT
	waitFor(t, "/readyz 503", 400*time.Millisecond, func() bool { c, _ := httpStatus(addr, "GET", "/readyz"); return c == 503 })
	if c := <-got; c != 200 {
		t.Errorf("the request in flight = %d, want 200", c)
	}
	if code := p.wait(t, 5*time.Second); code != 0 {
		t.Fatalf("exit code %d, want 0", code)
	}
	if !tcpRefused(addr) {
		t.Errorf("the listener is open after the exit")
	}
}

// A SIGTERM while the model is still loading (the engine is stuck in LoadModel and never answers Close): nothing is in flight, the
// close times out, the process still exits with 0.
func TestSigtermDuringLoadModel(t *testing.T) {
	llm, adm := freeAddr(t), freeAddr(t)
	api := &fakeAPI{}
	eng := &fakeEng{startDelay: time.Hour, closeHangs: true}
	p := startRun(t, baseArgs(llm, adm), fakeDeps(eng, api), testLimits)
	waitFor(t, "the listeners", 3*time.Second, func() bool { return !tcpRefused(llm) && !tcpRefused(adm) })
	t0 := time.Now()
	p.sig <- syscall.SIGTERM
	if code := p.wait(t, 5*time.Second); code != 0 {
		t.Fatalf("exit code %d, want 0; log:\n%s", code, p.log.String())
	}
	if d := time.Since(t0); d < testLimits.engineClose || d > 3*time.Second {
		t.Errorf("exit after %v, want about the %v budget of Close", d, testLimits.engineClose)
	}
	if eng.closeCalls.Load() != 1 {
		t.Errorf("Close called %d times", eng.closeCalls.Load())
	}
	if !hasMsg(logLines(t, p.log.String()), "closing the engine failed") {
		t.Errorf("the failed close was not logged")
	}
}

// A signal that arrives before run has started anything is kept in the channel and honoured once start-up is done.
func TestSignalBufferedBeforeStartup(t *testing.T) {
	llm, adm := freeAddr(t), freeAddr(t)
	api, eng := &fakeAPI{}, &fakeEng{}
	p := &proc{sig: make(chan os.Signal, 1), done: make(chan int, 1), log: &syncBuf{}}
	p.sig <- syscall.SIGTERM
	go func() { p.done <- run(baseArgs(llm, adm), p.sig, fakeDeps(eng, api), testLimits, p.log) }()
	if code := p.wait(t, 5*time.Second); code != 0 {
		t.Fatalf("exit code %d, want 0; log:\n%s", code, p.log.String())
	}
	if eng.startCalls.Load() != 1 || eng.closeCalls.Load() != 1 {
		t.Errorf("start %d, close %d; want 1 and 1", eng.startCalls.Load(), eng.closeCalls.Load())
	}
}

// A request that never finishes cannot keep the process alive past the drain limit; the exit code is still 0.
func TestDrainLimit(t *testing.T) {
	llm, adm := freeAddr(t), freeAddr(t)
	api := &fakeAPI{hold: time.Hour}
	eng := &fakeEng{}
	lim := testLimits
	lim.drainMax = 400 * time.Millisecond
	p := startRun(t, baseArgs(llm, adm), fakeDeps(eng, api), lim)
	waitFor(t, "/readyz 200", 3*time.Second, func() bool { c, _ := httpStatus(adm, "GET", "/readyz"); return c == 200 })
	go chat(llm)
	waitFor(t, "a request in flight", 3*time.Second, func() bool { return api.InFlight() == 1 })
	t0 := time.Now()
	p.sig <- syscall.SIGTERM
	if code := p.wait(t, 5*time.Second); code != 0 {
		t.Fatalf("exit code %d, want 0", code)
	}
	if d := time.Since(t0); d < lim.drainMax || d > 3*time.Second {
		t.Errorf("exit after %v, want about the %v limit of the drain", d, lim.drainMax)
	}
	lines := logLines(t, p.log.String())
	if !hasMsg(lines, "requests are still in flight at the end of the drain") {
		t.Errorf("the abandoned request was not logged")
	}
	if eng.closeCalls.Load() != 1 {
		t.Errorf("Close called %d times", eng.closeCalls.Load())
	}
}

// A second signal during the drain neither shortens it nor changes the exit code.
func TestSecondSignalIsIgnored(t *testing.T) {
	llm, adm := freeAddr(t), freeAddr(t)
	api := &fakeAPI{hold: 500 * time.Millisecond}
	eng := &fakeEng{}
	p := startRun(t, baseArgs(llm, adm), fakeDeps(eng, api), testLimits)
	waitFor(t, "/readyz 200", 3*time.Second, func() bool { c, _ := httpStatus(adm, "GET", "/readyz"); return c == 200 })
	got := make(chan int, 1)
	go func() { c, _ := chat(llm); got <- c }()
	waitFor(t, "a request in flight", 3*time.Second, func() bool { return api.InFlight() == 1 })
	p.sig <- syscall.SIGTERM
	time.Sleep(50 * time.Millisecond)
	select {
	case p.sig <- syscall.SIGTERM:
	default:
	}
	if c := <-got; c != 200 {
		t.Errorf("the request in flight = %d, want 200", c)
	}
	if code := p.wait(t, 5*time.Second); code != 0 || eng.closedAt.Load() < api.lastDone.Load() {
		t.Errorf("exit code %d; closed before the last answer: %v", code, eng.closedAt.Load() < api.lastDone.Load())
	}
}

// The header timeout runs from the first byte of a request, not from the end of the previous one: a connection that idles longer
// than the timeout between two requests still works.
func TestKeepAliveOutlivesTheHeaderTimeout(t *testing.T) {
	llm, adm := freeAddr(t), freeAddr(t)
	lim := testLimits
	lim.readHeader = 150 * time.Millisecond
	p := startRun(t, baseArgs(llm, adm), fakeDeps(&fakeEng{}, &fakeAPI{}), lim)
	waitFor(t, "the listeners", 3*time.Second, func() bool { return !tcpRefused(llm) && !tcpRefused(adm) })
	c, err := net.Dial("tcp", adm)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	br := bufio.NewReader(c)
	for i := 0; i < 3; i++ {
		if _, err := io.WriteString(c, "GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
			t.Fatalf("request %d: write: %v", i, err)
		}
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			t.Fatalf("request %d: %v (the connection was closed while idle)", i, err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("request %d: %d", i, resp.StatusCode)
		}
		time.Sleep(400 * time.Millisecond)
	}
	p.sig <- syscall.SIGTERM
	if code := p.wait(t, 5*time.Second); code != 0 {
		t.Errorf("exit code %d", code)
	}
}

// ---------------------------------------------------------------------------------------------------------------- real signals

// TestMain turns the test binary into the server of the fakes when F2REF_SERVER_HELPER is set: the same lines as main, the same run, with
// the signal channel fed by the operating system. The tests below send it real signals.
func TestMain(m *testing.M) {
	if os.Getenv("F2REF_SERVER_HELPER") == "1" {
		helperMain()
		return
	}
	os.Exit(m.Run())
}

func envDuration(name string) time.Duration {
	d, _ := time.ParseDuration(os.Getenv(name))
	return d
}

func helperMain() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	fmt.Fprintln(os.Stderr, "helper: signals registered")
	time.Sleep(envDuration("F2REF_HELPER_PAUSE")) // a window in which the test sends a SIGTERM before run has started anything
	api := &fakeAPI{hold: envDuration("F2REF_HELPER_HOLD")}
	eng := &fakeEng{startDelay: envDuration("F2REF_HELPER_LOAD"), closeHangs: os.Getenv("F2REF_HELPER_LOAD") != ""}
	os.Exit(run(os.Args[1:], sigCh, fakeDeps(eng, api), defaultLimits, os.Stderr))
}

type helper struct {
	cmd   *exec.Cmd
	lines chan string
	log   *syncBuf
}

func startHelper(t *testing.T, llm, adm string, env ...string) *helper {
	t.Helper()
	cmd := exec.Command(os.Args[0], baseArgs(llm, adm)...)
	cmd.Env = append(os.Environ(), append([]string{"F2REF_SERVER_HELPER=1"}, env...)...)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	h := &helper{cmd: cmd, lines: make(chan string, 1000), log: &syncBuf{}}
	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			h.log.Write([]byte(sc.Text() + "\n"))
			select {
			case h.lines <- sc.Text():
			default:
			}
		}
		close(h.lines)
	}()
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() }) // by PID, our own child; a no-op after Wait
	return h
}

func (h *helper) waitLine(t *testing.T, substr string, within time.Duration) {
	t.Helper()
	deadline := time.After(within)
	for {
		select {
		case l, ok := <-h.lines:
			if !ok {
				t.Fatalf("the helper ended without printing %q; log:\n%s", substr, h.log.String())
			}
			if strings.Contains(l, substr) {
				return
			}
		case <-deadline:
			t.Fatalf("no log line containing %q within %v; log:\n%s", substr, within, h.log.String())
		}
	}
}

func (h *helper) exit(t *testing.T, within time.Duration) (code int, sig string) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- h.cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(within):
		t.Fatalf("the helper did not exit within %v; log:\n%s", within, h.log.String())
	}
	st := h.cmd.ProcessState
	if ws, ok := st.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return -1, ws.Signal().String()
	}
	return st.ExitCode(), ""
}

// The process is not killed by SIGTERM: the requests in flight are answered, the exit status is 0 (and not 143 or "terminated").
func TestRealSigterm(t *testing.T) {
	llm, adm := freeAddr(t), freeAddr(t)
	h := startHelper(t, llm, adm, "F2REF_HELPER_HOLD=1200ms")
	waitFor(t, "/readyz 200", 10*time.Second, func() bool { c, _ := httpStatus(adm, "GET", "/readyz"); return c == 200 })
	type result struct {
		code int
		body string
		at   time.Time
	}
	results := make(chan result, 6)
	for i := 0; i < 6; i++ {
		go func() { c, b := chat(llm); results <- result{c, b, time.Now()} }()
	}
	waitFor(t, "six requests in flight", 5*time.Second, func() bool {
		_, n := httpStatus(llm, "GET", "/_inflight")
		return n == "6"
	})
	if err := h.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "/readyz 503", 500*time.Millisecond, func() bool { c, _ := httpStatus(adm, "GET", "/readyz"); return c != 200 })
	if code, _ := chat(llm); code != 503 {
		t.Errorf("a chat request after SIGTERM = %d, want 503", code)
	}
	var last time.Time
	for i := 0; i < 6; i++ {
		r := <-results
		if r.code != 200 || r.body != "done" {
			t.Errorf("a request in flight at SIGTERM = %d %q", r.code, r.body)
		}
		if r.at.After(last) {
			last = r.at
		}
	}
	code, sig := h.exit(t, 10*time.Second)
	exited := time.Now()
	if code != 0 {
		t.Fatalf("exit status %d (signal %q), want 0; log:\n%s", code, sig, h.log.String())
	}
	// the process outlived its last request (it was told to stop 1 s before that request could finish)
	if exited.Before(last.Add(-20 * time.Millisecond)) {
		t.Errorf("the process exited at %v, before the last request was answered at %v", exited, last)
	}
}

// SIGINT takes the same path.
func TestRealSigint(t *testing.T) {
	llm, adm := freeAddr(t), freeAddr(t)
	h := startHelper(t, llm, adm)
	waitFor(t, "/readyz 200", 10*time.Second, func() bool { c, _ := httpStatus(adm, "GET", "/readyz"); return c == 200 })
	h.cmd.Process.Signal(syscall.SIGINT)
	if code, sig := h.exit(t, 10*time.Second); code != 0 {
		t.Fatalf("exit status %d (signal %q), want 0", code, sig)
	}
}

// SIGTERM while the model is loading: exit status 0 once the close has timed out.
func TestRealSigtermDuringLoad(t *testing.T) {
	llm, adm := freeAddr(t), freeAddr(t)
	h := startHelper(t, llm, adm, "F2REF_HELPER_LOAD=1h")
	h.waitLine(t, "listening", 10*time.Second)
	if code, _ := httpStatus(adm, "GET", "/readyz"); code != 503 {
		t.Errorf("/readyz while loading = %d, want 503", code)
	}
	h.cmd.Process.Signal(syscall.SIGTERM)
	code, sig := h.exit(t, 15*time.Second)
	if code != 0 {
		t.Fatalf("exit status %d (signal %q), want 0; log:\n%s", code, sig, h.log.String())
	}
}

// SIGTERM in the window between the registration and the start of run (the start-up of the real server: parameters, tokenizer,
// listeners): it waits in the channel and the process still exits with 0.
func TestRealSigtermBeforeStartup(t *testing.T) {
	// No client dials the helper. Let the kernel allocate both ports after its pause,
	// since a port selected earlier can be reused. Two loopback spellings keep
	// the API and admin on separate listeners without requiring DNS or IPv6.
	h := startHelper(t, "127.0.0.1:0", "[::ffff:127.0.0.1]:0", "F2REF_HELPER_PAUSE=500ms")
	h.waitLine(t, "signals registered", 10*time.Second)
	h.cmd.Process.Signal(syscall.SIGTERM)
	code, sig := h.exit(t, 15*time.Second)
	if code != 0 {
		t.Fatalf("exit status %d (signal %q), want 0; log:\n%s", code, sig, h.log.String())
	}
	if !strings.Contains(h.log.String(), "signal received; draining") {
		t.Errorf("the buffered signal was not honoured; log:\n%s", h.log.String())
	}
}
