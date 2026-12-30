// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package process

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// ---- an app for the tests ----

// fakeApp answers POST /work after hold, and after Leave with a 503. It notes the order in which the process calls it.
type fakeApp struct {
	hold       time.Duration
	closeHangs bool // Close waits for its context, like an engine that is stuck in LoadModel

	leaving atomic.Bool
	working atomic.Int64

	mu    sync.Mutex
	calls []string
}

func (a *fakeApp) note(call string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, call)
}

func (a *fakeApp) order() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return strings.Join(a.calls, " ")
}

func (a *fakeApp) app(addrs ...string) App {
	work := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet: // for the tests that drive a helper process
			fmt.Fprint(w, a.working.Load())
		case a.leaving.Load():
			http.Error(w, "shutting down", http.StatusServiceUnavailable)
		default:
			a.working.Add(1)
			defer a.working.Add(-1)
			time.Sleep(a.hold)
			a.note("answer")
			io.WriteString(w, "done")
		}
	})
	app := App{
		Start: func() { a.note("start") },
		Leave: func() {
			a.note("leave")
			a.leaving.Store(true)
		},
		Done: func() bool { return a.working.Load() == 0 },
		Close: func(ctx context.Context) error {
			a.note("close")
			if a.closeHangs {
				<-ctx.Done()
			}
			return ctx.Err()
		},
	}
	for _, addr := range addrs {
		app.Sites = append(app.Sites, Site{Addr: addr, Handler: work})
	}
	return app
}

var testLimits = Limits{Poll: 10 * time.Millisecond, Drain: 5 * time.Second, Close: 300 * time.Millisecond, HTTPClose: 300 * time.Millisecond,
	ReadHeader: time.Second}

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

type proc struct {
	sig  chan os.Signal
	exit chan int
	log  *syncBuf
}

func start(app App, lim Limits) *proc {
	p := &proc{sig: make(chan os.Signal, 1), exit: make(chan int, 1), log: &syncBuf{}}
	go func() { p.exit <- Run(app, p.sig, lim, slog.New(slog.NewJSONHandler(p.log, nil))) }()
	return p
}

func (p *proc) wait(t *testing.T) int {
	t.Helper()
	select {
	case code := <-p.exit:
		return code
	case <-time.After(10 * time.Second):
		t.Fatalf("the process does not end; its log:\n%s", p.log)
		return -1
	}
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

func refused(addr string) bool {
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err == nil {
		c.Close()
	}
	return err != nil
}

func request(addr, method string) (int, string) {
	req, err := http.NewRequest(method, "http://"+addr+"/work", nil)
	if err != nil {
		return -1, err.Error()
	}
	c := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := c.Do(req)
	if err != nil {
		return -1, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
	}
}

// ---- the life of a process ----

// The work that is under way when the signal comes is done to its end; then the app closes, then the addresses.
func TestDrain(t *testing.T) {
	first, second := freeAddr(t), freeAddr(t)
	a := &fakeApp{hold: 500 * time.Millisecond}
	p := start(a.app(first, second), testLimits)
	waitFor(t, "the addresses", func() bool { return !refused(first) && !refused(second) })
	results := make(chan string, 4)
	for i := range 4 {
		addr := []string{first, second}[i%2]
		go func() {
			code, body := request(addr, "POST")
			results <- fmt.Sprintf("%d %s", code, body)
		}()
	}
	waitFor(t, "four requests under way", func() bool { return a.working.Load() == 4 })
	p.sig <- syscall.SIGTERM
	waitFor(t, "Leave", a.leaving.Load)
	if code, _ := request(first, "POST"); code != 503 {
		t.Errorf("a request after the signal gets %d, want the 503 of the app", code)
	}
	for range 4 {
		if got := <-results; got != "200 done" {
			t.Errorf("a request that was under way gets %q", got)
		}
	}
	if code := p.wait(t); code != 0 {
		t.Fatalf("exit code %d; the log:\n%s", code, p.log)
	}
	if got, want := a.order(), "start leave answer answer answer answer close"; got != want {
		t.Errorf("the order is %q, want %q", got, want)
	}
	if !refused(first) || !refused(second) {
		t.Error("an address is still open")
	}
	for _, msg := range []string{`"listening"`, `"signal received; draining"`, `"drained"`, `"exit"`} {
		if !strings.Contains(p.log.String(), msg) {
			t.Errorf("the log has no line %s", msg)
		}
	}
}

// Work that does not end, and an app that does not close, hold the process up for the time of the limits and no longer. The exit code is
// still 0.
func TestLimits(t *testing.T) {
	addr := freeAddr(t)
	a := &fakeApp{hold: time.Hour, closeHangs: true}
	lim := testLimits
	lim.Drain = 400 * time.Millisecond
	p := start(a.app(addr), lim)
	waitFor(t, "the address", func() bool { return !refused(addr) })
	go request(addr, "POST")
	waitFor(t, "a request under way", func() bool { return a.working.Load() == 1 })
	begin := time.Now()
	p.sig <- syscall.SIGTERM
	if code := p.wait(t); code != 0 {
		t.Fatalf("exit code %d", code)
	}
	if took, least := time.Since(begin), lim.Drain+lim.Close+lim.HTTPClose; took < least || took > least+3*time.Second {
		t.Errorf("the process took %v to end, the limits add up to %v", took, least)
	}
	for _, msg := range []string{`"the drain has taken too long"`, `"closing failed"`} {
		if !strings.Contains(p.log.String(), msg) {
			t.Errorf("the log has no line %s", msg)
		}
	}
}

func TestDefaultLimitsFitTheGracePeriod(t *testing.T) {
	d := DefaultLimits
	if all := d.Poll + d.Drain + d.Close + d.HTTPClose; all >= 59*time.Second {
		t.Errorf("a slow end takes %v, and the node agent kills after 60 s", all)
	}
}

// A signal that comes before the process works is kept.
func TestSignalBeforeStart(t *testing.T) {
	a := &fakeApp{}
	sig := make(chan os.Signal, 1)
	sig <- syscall.SIGTERM
	if code := Run(a.app(freeAddr(t)), sig, testLimits, slog.New(slog.DiscardHandler)); code != 0 {
		t.Fatalf("exit code %d", code)
	}
	if got := a.order(); got != "start leave close" {
		t.Errorf("the order is %q", got)
	}
}

// A second signal neither shortens the drain nor changes the exit code.
func TestSecondSignal(t *testing.T) {
	addr := freeAddr(t)
	a := &fakeApp{hold: 400 * time.Millisecond}
	p := start(a.app(addr), testLimits)
	waitFor(t, "the address", func() bool { return !refused(addr) })
	got := make(chan int, 1)
	go func() {
		code, _ := request(addr, "POST")
		got <- code
	}()
	waitFor(t, "a request under way", func() bool { return a.working.Load() == 1 })
	p.sig <- syscall.SIGTERM
	waitFor(t, "Leave", a.leaving.Load)
	p.sig <- syscall.SIGTERM
	if code := <-got; code != 200 {
		t.Errorf("the request under way gets %d", code)
	}
	if code := p.wait(t); code != 0 || a.order() != "start leave answer close" {
		t.Errorf("exit code %d, order %q", code, a.order())
	}
}

// With one address taken the process ends at once, and no address stays open.
func TestAddressTaken(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	free := freeAddr(t)
	for _, addrs := range [][]string{{free, taken.Addr().String()}, {taken.Addr().String(), free}} {
		a := &fakeApp{}
		if code := start(a.app(addrs...), testLimits).wait(t); code != 1 {
			t.Errorf("%v: exit code %d, want 1", addrs, code)
		}
		if !refused(free) || a.order() != "" {
			t.Errorf("%v: the free address is open or the app has begun (%q)", addrs, a.order())
		}
	}
}

// The time for a header begins with its first byte, so a connection may rest for longer than that between two requests.
func TestAConnectionMayRest(t *testing.T) {
	addr := freeAddr(t)
	lim := testLimits
	lim.ReadHeader = 150 * time.Millisecond
	p := start((&fakeApp{}).app(addr), lim)
	waitFor(t, "the address", func() bool { return !refused(addr) })
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	in := bufio.NewReader(c)
	for i := range 3 {
		if _, err := io.WriteString(c, "GET /work HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
			t.Fatalf("request %d: %v", i+1, err)
		}
		resp, err := http.ReadResponse(in, nil)
		if err != nil {
			t.Fatalf("request %d: %v", i+1, err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		time.Sleep(400 * time.Millisecond)
	}
	p.sig <- syscall.SIGTERM
	if code := p.wait(t); code != 0 {
		t.Errorf("exit code %d", code)
	}
}

// ---- the small helpers ----

func TestCheckAddr(t *testing.T) {
	for addr, ok := range map[string]bool{"10.77.0.11:8000": true, "127.0.0.1:0": true, "0.0.0.0:8001": true, "[::1]:8000": true,
		"10.77.0.11:7070": false, ":9464": false, "10.0.0.1": false, "10.0.0.1:x": false, "10.0.0.1:-1": false, "10.0.0.1:70000": false} {
		if err := CheckAddr(addr, []int{7070, 7071, 9464}); (err == nil) != ok {
			t.Errorf("%s: %v, want it accepted: %t", addr, err, ok)
		}
	}
}

// The test binary has no share/ next to its directory.
func TestVocabOfTheNode(t *testing.T) {
	if got := Vocab(); got != "/opt/infracraftbench/share/simtok-v0.merges" {
		t.Errorf("the vocabulary is %s", got)
	}
}

// ---- real signals ----

// The commands register the signals before anything else: one that comes during the start-up is kept, not fatal.
func TestTheCommandsRegisterTheirSignalsFirst(t *testing.T) {
	for _, name := range []string{"f2ref-gateway", "f2ref-worker"} {
		src, err := os.ReadFile(filepath.Join("..", "..", "cmd", name, "main.go"))
		if err != nil {
			t.Fatal(err)
		}
		_, body, _ := strings.Cut(string(src), "\nfunc main() {\n")
		first := "\tsigCh := make(chan os.Signal, 1)\n\tsignal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)"
		if !strings.HasPrefix(body, first) {
			t.Errorf("%s: main begins with\n%.200s\nwant\n%s", name, body, first)
		}
	}
}

const helperEnv = "F2REF_PROCESS_HELPER"

// TestMain turns the test binary into a process that begins like the commands (the signals first) and runs a fakeApp at the address in
// the environment.
func TestMain(m *testing.M) {
	addr := os.Getenv(helperEnv)
	if addr == "" {
		os.Exit(m.Run())
	}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	fmt.Fprintln(os.Stderr, "signals registered")
	if slices.Contains(os.Args[1:], "slow-start") {
		time.Sleep(500 * time.Millisecond)
	}
	a := &fakeApp{hold: time.Second, closeHangs: slices.Contains(os.Args[1:], "stuck")}
	os.Exit(Run(a.app(addr), sigCh, DefaultLimits, slog.New(slog.NewJSONHandler(os.Stderr, nil))))
}

type helper struct {
	t    *testing.T
	addr string
	cmd  *exec.Cmd
	log  *syncBuf
}

func startHelper(t *testing.T, args ...string) *helper {
	t.Helper()
	h := &helper{t: t, addr: freeAddr(t), log: &syncBuf{}}
	h.cmd = exec.Command(os.Args[0], args...)
	h.cmd.Env = append(os.Environ(), helperEnv+"="+h.addr)
	h.cmd.Stderr = h.log
	if err := h.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.cmd.Process.Kill() })
	return h
}

func (h *helper) signal(sig syscall.Signal) {
	h.t.Helper()
	if err := h.cmd.Process.Signal(sig); err != nil {
		h.t.Fatal(err)
	}
}

// checkExit waits for the end of the process, which has to be an exit with code 0 and not the work of the signal.
func (h *helper) checkExit() {
	h.t.Helper()
	timer := time.AfterFunc(15*time.Second, func() { h.cmd.Process.Kill() })
	defer timer.Stop()
	if err := h.cmd.Wait(); err != nil {
		h.t.Fatalf("the process ended with %v, want the exit code 0; its log:\n%s", err, h.log)
	}
}

func TestRealSignals(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGINT} {
		t.Run(sig.String(), func(t *testing.T) {
			h := startHelper(t)
			waitFor(t, "the address", func() bool { return !refused(h.addr) })
			results := make(chan string, 6)
			for range 6 {
				go func() {
					code, body := request(h.addr, "POST")
					results <- fmt.Sprintf("%d %s", code, body)
				}()
			}
			waitFor(t, "six requests under way", func() bool {
				_, n := request(h.addr, "GET")
				return n == "6"
			})
			h.signal(sig)
			for range 6 {
				if got := <-results; got != "200 done" {
					t.Errorf("a request that was under way gets %q", got)
				}
			}
			h.checkExit()
		})
	}
}

// The start of a real command takes a while (parameters, vocabulary, addresses), and an engine in LoadModel does not close at once.
func TestRealSignalDuringStartUp(t *testing.T) {
	h := startHelper(t, "slow-start", "stuck")
	waitFor(t, "the first line", func() bool { return strings.Contains(h.log.String(), "signals registered") })
	h.signal(syscall.SIGTERM)
	h.checkExit()
	if !strings.Contains(h.log.String(), "signal received; draining") {
		t.Errorf("the log says nothing of the signal:\n%s", h.log)
	}
}
