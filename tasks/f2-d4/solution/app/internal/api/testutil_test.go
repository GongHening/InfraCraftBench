// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"f2ref"
	"f2ref/internal/params"
	"f2ref/internal/shared"
	"f2ref/internal/tenant"
)

// testParams are the real task parameters (params.json), never a literal of the test.
func testParams(tb testing.TB) *params.Params {
	tb.Helper()
	p, err := params.Load(f2ref.ParamsJSON)
	if err != nil {
		tb.Fatalf("params.Load(params.json): %v", err)
	}
	return p
}

// ---- the tenants ----

const (
	activeKey    = "sk-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	suspendedKey = "sk-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func testTenants(tb testing.TB) *tenant.Directory {
	tb.Helper()
	d, err := tenant.NewDirectory([]tenant.Tenant{
		{ID: "bench", Status: "active", APIKey: activeKey}, {ID: "paused", Status: "suspended", APIKey: suspendedKey}})
	if err != nil {
		tb.Fatal(err)
	}
	return d
}

// signer is the transport of a client that has an API key: it adds the key to a request without an Authorization header.
type signer struct{ *http.Transport }

func (s signer) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Header["Authorization"] == nil {
		r = r.Clone(r.Context())
		r.Header.Set("Authorization", "Bearer "+activeKey)
	}
	return s.Transport.RoundTrip(r)
}

// ---- the fake tokenizer ----

// fakeTok encodes a chat like simtok does, with one token per byte of a content: BOS, then ROLE + the bytes + END for every message, then
// ASSISTANT. "Hi" in one user message is [1 5 88 121 7 6], as with the real tokenizer, and a user message of n ASCII bytes makes n + 4 tokens.
type fakeTok struct {
	mu        sync.Mutex
	err       error
	fixedLen  int // when > 0 the prompt is padded or cut to this many tokens
	last      []shared.Message
	calls     int
	panicWith any // when not nil, EncodeChat panics with it
}

func (f *fakeTok) EncodeChat(msgs []shared.Message) ([]uint32, error) {
	f.mu.Lock()
	f.calls++
	f.last = append([]shared.Message(nil), msgs...)
	err, fixed, boom := f.err, f.fixedLen, f.panicWith
	f.mu.Unlock()
	if boom != nil {
		panic(boom)
	}
	if err != nil {
		return nil, err
	}
	out := []uint32{1}
	for _, m := range msgs {
		role := map[string]uint32{"system": 4, "user": 5, "assistant": 6}[m.Role]
		out = append(out, role)
		for i := 0; i < len(m.Content); i++ {
			out = append(out, 16+uint32(m.Content[i]))
		}
		out = append(out, 7)
	}
	out = append(out, 6)
	if fixed > 0 {
		for len(out) < fixed {
			out = append(out, 16)
		}
		out = out[:fixed]
	}
	return out, nil
}

func (f *fakeTok) lastMessages() []shared.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]shared.Message(nil), f.last...)
}

func (f *fakeTok) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// ---- the fake engine ----

// fakeEngine is shared.Engine for the tests of the API: every job runs a script in its own goroutine that delivers the events.
type fakeEngine struct {
	mu        sync.Mutex
	started   bool
	limit     int
	submitErr error
	script    func(*fakeJob)
	jobs      []*fakeJob

	startedHook func() // runs inside Started(), outside the lock
}

func newFakeEngine() *fakeEngine {
	return &fakeEngine{started: true, limit: 8192, script: say("stop", "ok")}
}

// fakeJob is one job of the fake engine.
type fakeJob struct {
	Job *shared.Job
	H   *shared.Handle

	ch     chan shared.Event
	cancel chan struct{} // closed by the first Cancel
	stop   chan struct{} // closed by the test cleanup: every script ends
	done   chan struct{} // closed when the script has ended and Events is closed

	mu          sync.Mutex
	cancels     int
	cancelledAt time.Time
}

func (f *fakeEngine) Submit(j *shared.Job) (*shared.Handle, error) {
	f.mu.Lock()
	if f.submitErr != nil {
		err := f.submitErr
		f.mu.Unlock()
		return nil, err
	}
	ch := make(chan shared.Event, j.MaxTokens+1) // as the real engine: the engine never blocks on Events
	fj := &fakeJob{Job: j, ch: ch, cancel: make(chan struct{}), stop: make(chan struct{}), done: make(chan struct{})}
	fj.H = &shared.Handle{ID: uint64(len(f.jobs) + 1), Events: ch}
	f.jobs = append(f.jobs, fj)
	script := f.script
	f.mu.Unlock()
	go func() {
		defer close(fj.done)
		defer close(ch)
		script(fj)
	}()
	return fj.H, nil
}

func (f *fakeEngine) Cancel(h *shared.Handle) {
	f.mu.Lock()
	var fj *fakeJob
	for _, j := range f.jobs {
		if j.H == h {
			fj = j
		}
	}
	f.mu.Unlock()
	if fj == nil {
		return
	}
	fj.mu.Lock()
	defer fj.mu.Unlock()
	fj.cancels++
	if fj.cancels == 1 {
		fj.cancelledAt = time.Now()
		close(fj.cancel)
	}
}

func (f *fakeEngine) Flush(context.Context) (int, error) { return 0, nil }
func (f *fakeEngine) Idle() bool                         { return true }
func (f *fakeEngine) Close(context.Context) error        { return nil }
func (f *fakeEngine) Loaded() bool                       { return f.Started() }

func (f *fakeEngine) Started() bool {
	f.mu.Lock()
	started, hook := f.started, f.startedHook
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return started
}

func (f *fakeEngine) ContextLimit() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.started {
		return 0
	}
	return f.limit
}

func (f *fakeEngine) set(fn func(*fakeEngine)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

func (f *fakeEngine) submitted() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.jobs)
}

func (f *fakeEngine) job(i int) *fakeJob {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.jobs[i]
}

func (f *fakeEngine) releaseAll() {
	f.mu.Lock()
	jobs := append([]*fakeJob(nil), f.jobs...)
	f.mu.Unlock()
	for _, j := range jobs {
		j.release()
	}
	for _, j := range jobs {
		<-j.done
	}
}

func (j *fakeJob) release() {
	select {
	case <-j.stop:
	default:
		close(j.stop)
	}
}

func (j *fakeJob) cancelInfo() (n int, at time.Time) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.cancels, j.cancelledAt
}

// emit delivers an event; it reports false when the job was cancelled or the test is over.
func (j *fakeJob) emit(ev shared.Event) bool {
	if ev.At.IsZero() {
		ev.At = time.Now()
	}
	select {
	case j.ch <- ev:
		return true
	case <-j.cancel:
		return false
	case <-j.stop:
		return false
	}
}

// wait blocks until the gate is closed; it reports false when the job was cancelled or the test is over.
func (j *fakeJob) wait(gate <-chan struct{}) bool {
	select {
	case <-gate:
		return true
	case <-j.cancel:
		return false
	case <-j.stop:
		return false
	}
}

func (j *fakeJob) sleep(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-j.cancel:
		return false
	case <-j.stop:
		return false
	}
}

// tokenEvent is the n-th token event (1-based) of a script.
func tokenEvent(n int, text string) shared.Event {
	return shared.Event{Index: n, Token: uint32(1000 + n), Text: text}
}

// say delivers one token event per text at once; the last one ends the job with the finish reason.
func say(finish string, texts ...string) func(*fakeJob) {
	return func(j *fakeJob) {
		for i, tx := range texts {
			ev := tokenEvent(i+1, tx)
			if i == len(texts)-1 {
				ev.Final, ev.Finish = true, finish
			}
			if !j.emit(ev) {
				return
			}
		}
	}
}

// sayThenFail delivers the texts as token events and then the failure of the job.
func sayThenFail(err error, texts ...string) func(*fakeJob) {
	return func(j *fakeJob) {
		for i, tx := range texts {
			if !j.emit(tokenEvent(i+1, tx)) {
				return
			}
		}
		j.emit(shared.Event{Err: err})
	}
}

// holdThen waits for the gate and then runs the script.
func holdThen(gate <-chan struct{}, then func(*fakeJob)) func(*fakeJob) {
	return func(j *fakeJob) {
		if j.wait(gate) {
			then(j)
		}
	}
}

// ---- the fake observer ----

type obsCall struct {
	kind  string // "response", "ttft" or "tpot"
	model string
	code  int
	d     time.Duration
}

type fakeObs struct {
	mu    sync.Mutex
	calls []obsCall
}

func (o *fakeObs) Response(model string, code int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.calls = append(o.calls, obsCall{kind: "response", model: model, code: code})
}

func (o *fakeObs) TTFT(d time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.calls = append(o.calls, obsCall{kind: "ttft", d: d})
}

func (o *fakeObs) TPOT(d time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.calls = append(o.calls, obsCall{kind: "tpot", d: d})
}

func (o *fakeObs) all() []obsCall {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]obsCall(nil), o.calls...)
}

func (o *fakeObs) of(kind string) []obsCall {
	var out []obsCall
	for _, c := range o.all() {
		if c.kind == kind {
			out = append(out, c)
		}
	}
	return out
}

// ---- the harness ----

type harness struct {
	t    *testing.T
	p    *params.Params
	tok  *fakeTok
	eng  *fakeEngine
	obs  *fakeObs
	srv  *Server
	ts   *httptest.Server
	cli  *http.Client
	logs *syncBuffer
	seq  int
	mu   sync.Mutex

	expectPanicLog bool // the test makes the handler panic on purpose
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// newHarness starts the API on a real TCP listener with a fake engine, a fake tokenizer and a fake observer. cfg may change the
// parameters (a copy of the real ones) before the server is made.
func newHarness(t *testing.T, cfg ...func(*params.Params)) *harness {
	t.Helper()
	p := *testParams(t)
	for _, fn := range cfg {
		fn(&p)
	}
	h := &harness{t: t, p: &p, tok: &fakeTok{}, eng: newFakeEngine(), obs: &fakeObs{}, logs: &syncBuffer{}}
	log := slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	h.srv = New(Config{Params: &p, Auth: testTenants(t), Tok: h.tok, Engine: h.eng, Obs: h.obs, Log: log})
	h.ts = httptest.NewServer(h.srv.Handler())
	h.cli = &http.Client{Transport: signer{&http.Transport{MaxIdleConnsPerHost: 8}}, Timeout: 60 * time.Second}
	t.Cleanup(func() {
		h.eng.releaseAll()
		h.cli.CloseIdleConnections()
		h.ts.CloseClientConnections()
		h.ts.Close()
		if !h.expectPanicLog && strings.Contains(h.logs.String(), "panic in the handler") {
			t.Errorf("the handler panicked:\n%s", h.logs.String())
		}
	})
	return h
}

func (h *harness) addr() string { return h.ts.Listener.Addr().String() }

func (h *harness) nextTag() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.seq++
	return fmt.Sprintf("t-%d", h.seq)
}

// reply is a complete HTTP response.
type reply struct {
	status int
	header http.Header
	body   []byte
	chunks bool // sent with chunked transfer coding
}

// try sends the body to the chat completions path with a fresh request id and the given extra headers ("Name", "value" pairs; a
// pair with the name of the request id replaces it). It may be called from any goroutine.
func (h *harness) try(body string, hdr []string) (reply, error) {
	req, err := http.NewRequest(http.MethodPost, h.ts.URL+chatPath, strings.NewReader(body))
	if err != nil {
		return reply{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(h.p.Headers.RequestID, h.nextTag())
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := h.cli.Do(req)
	if err != nil {
		return reply{}, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return reply{}, err
	}
	return reply{status: resp.StatusCode, header: resp.Header, body: b, chunks: len(resp.TransferEncoding) > 0 && resp.TransferEncoding[0] == "chunked"}, nil
}

// post is try for the goroutine of the test: a failure ends the test.
func (h *harness) post(body string, hdr ...string) reply {
	h.t.Helper()
	r, err := h.try(body, hdr)
	if err != nil {
		h.t.Fatalf("POST: %v", err)
	}
	return r
}

// errorObject decodes {"error": {...}} and checks that all four members are there.
func errorObject(t *testing.T, r reply) (typ string, param, code any, msg string) {
	t.Helper()
	var top map[string]json.RawMessage
	if err := json.Unmarshal(r.body, &top); err != nil || len(top) != 1 || top["error"] == nil {
		t.Fatalf("not an error response: %q (%v)", r.body, err)
	}
	var obj map[string]any
	if err := json.Unmarshal(top["error"], &obj); err != nil {
		t.Fatalf("error object: %v", err)
	}
	for _, k := range []string{"message", "type", "param", "code"} {
		if _, ok := obj[k]; !ok {
			t.Fatalf("error object %q lacks %q", top["error"], k)
		}
	}
	if len(obj) != 4 {
		t.Fatalf("error object has other members: %q", top["error"])
	}
	typ, _ = obj["type"].(string)
	msg, _ = obj["message"].(string)
	return typ, obj["param"], obj["code"], msg
}

// ---- raw TCP ----

type rawConn struct {
	t    *testing.T
	conn *net.TCPConn
	br   *bufio.Reader
}

func (h *harness) dial() *rawConn {
	h.t.Helper()
	c, err := net.Dial("tcp", h.addr())
	if err != nil {
		h.t.Fatal(err)
	}
	rc := &rawConn{t: h.t, conn: c.(*net.TCPConn), br: bufio.NewReader(c)}
	h.t.Cleanup(func() { _ = rc.conn.Close() })
	return rc
}

// request is bareRequest with an API key.
func request(path string, headerLines []string, body string) []byte {
	return bareRequest(path, append([]string{"Authorization: Bearer " + activeKey}, headerLines...), body)
}

// bareRequest builds the bytes of a POST with exactly the given header lines ("Name: value", no CR LF) and the body; Content-Length is
// the length of the body unless a line sets it.
func bareRequest(path string, headerLines []string, body string) []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, "POST %s HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\n", path)
	hasLen := false
	for _, l := range headerLines {
		if strings.HasPrefix(strings.ToLower(l), "content-length:") {
			hasLen = true
		}
		b.WriteString(l + "\r\n")
	}
	if !hasLen {
		fmt.Fprintf(&b, "Content-Length: %d\r\n", len(body))
	}
	b.WriteString("\r\n")
	b.WriteString(body)
	return b.Bytes()
}

func (c *rawConn) send(b []byte) {
	c.t.Helper()
	if _, err := c.conn.Write(b); err != nil {
		c.t.Fatalf("write: %v", err)
	}
}

// response reads one response; the body is read to its end (chunked coding decoded).
func (c *rawConn) response(timeout time.Duration) (*http.Response, []byte) {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
	resp, err := http.ReadResponse(c.br, nil)
	if err != nil {
		c.t.Fatalf("reading the status line and headers: %v", err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		c.t.Fatalf("reading the body: %v", err)
	}
	return resp, b
}

// closeFIN sends a FIN (the client still could read).
func (c *rawConn) closeFIN() { _ = c.conn.CloseWrite() }

// closeRST closes the connection with a reset.
func (c *rawConn) closeRST() {
	_ = c.conn.SetLinger(0)
	_ = c.conn.Close()
}

// sseEvents splits the body of a stream into its events: each is "data: " + one line + a blank line. It fails on anything else.
func sseEvents(t *testing.T, body []byte) []string {
	t.Helper()
	s := string(body)
	var events []string
	for len(s) > 0 {
		i := strings.Index(s, "\n\n")
		if i < 0 {
			t.Fatalf("stream ends inside an event: %q", s)
		}
		line := s[:i]
		if !strings.HasPrefix(line, "data: ") || strings.ContainsAny(line, "\r\n") {
			t.Fatalf("not a data event: %q", line)
		}
		events = append(events, strings.TrimPrefix(line, "data: "))
		s = s[i+2:]
	}
	return events
}

// waitFor polls cond until it holds or the timeout passes.
func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(time.Millisecond)
	}
}

// userBody is the body of a request with one user message.
func userBody(content string, extra string) string {
	b, _ := json.Marshal(content)
	if extra != "" {
		extra = "," + extra
	}
	return `{"model":"sim-7b-v1","messages":[{"role":"user","content":` + string(b) + `}]` + extra + `}`
}
