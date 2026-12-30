// Command idnode is the InfraCraftBench node agent (interfaces/deploy.md Section 4),
// local-process backend: a "node" is a set of directories plus a CPU set; the
// agent starts services as process groups pinned to those CPUs.
//
// Besides the agent API used by deploy.sh, it serves grader-only endpoints
// (separate token) used by the fault controller and the readiness gate:
//
//	POST /grader/signal   {"name": "kv", "signal": "TERM|KILL|STOP|CONT", "group": false}
//	GET  /grader/procstat → per-service pids, RSS and open fds of the whole process tree
//	GET  /grader/events   → service lifecycle events (start, exit, restart)
//	POST /grader/clock    {"offset_ms": N} shift CLOCK_REALTIME of every service process by N ms
//	GET  /grader/clock    → current offset and per-process clock-hook reports (see clock.go)
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

var (
	name        = flag.String("name", "n1", "node name")
	listen      = flag.String("listen", "127.0.0.1:7070", "agent API address")
	address     = flag.String("address", "127.0.0.1", "node address reported to services")
	token       = flag.String("token", "", "agent token (deploy.sh)")
	deployTok   = flag.String("deployment-token", "", "token given to services as IDD_NODE_TOKEN; also accepted by the agent API")
	graderTok   = flag.String("grader-token", "", "token for /grader endpoints")
 graderFile = flag.String("grader-token-file", "", "root-only grader token")
	appDir      = flag.String("app-dir", "", "IDD_APP_DIR")
	dataDir     = flag.String("data-dir", "", "IDD_DATA_DIR")
	tmpDir      = flag.String("tmp-dir", "", "IDD_TMP_DIR")
	logDir      = flag.String("log-dir", "", "service logs")
	cpus        = flag.Int("cpus", 1, "reported cpus")
	memMB       = flag.Int("mem-mb", 1024, "reported memory")
	cpuset      = flag.String("cpuset", "", "pin the agent and all services to these CPUs, e.g. 0-3")
	nodesAPI    = flag.String("nodes-api", "", "IDD_NODES_API value")
	otlp        = flag.String("otlp", "", "OTEL_EXPORTER_OTLP_ENDPOINT value")
	runAs       = flag.String("run-as", "", "uid:gid for services when the agent runs as root (spec §19.3: uid 1000, no capabilities)")
	reservedEnv = []string{"IDD_NODE", "IDD_NODES_API", "IDD_NODE_TOKEN", "IDD_DATA_DIR", "IDD_APP_DIR", "IDD_TMP_DIR", "OTEL_EXPORTER_OTLP_ENDPOINT"}
	nameRe      = regexp.MustCompile(`^[a-z0-9-]{1,32}$`)
)

type service struct {
	mu        sync.Mutex
	Name      string            `json:"name"`
	Command   []string          `json:"command"`
	Env       map[string]string `json:"env"`
	Restart   string            `json:"restart"`
	state     string
	pid       int
	restarts  int
	exitCode  *int
	startedAt int64
	stopping  bool
	cmd       *exec.Cmd
	done      chan struct{}
}

type svcView struct {
	Name        string `json:"name"`
	State       string `json:"state"`
	Pid         int    `json:"pid"`
	Restarts    int    `json:"restarts"`
	ExitCode    *int   `json:"exit_code"`
	StartedAtMs int64  `json:"started_at_ms"`
}

func (s *service) view() svcView {
	s.mu.Lock()
	defer s.mu.Unlock()
	return svcView{s.Name, s.state, s.pid, s.restarts, s.exitCode, s.startedAt}
}

type lifecycleEvent struct {
	TimeMs  int64  `json:"time_ms"`
	Service string `json:"service"`
	Kind    string `json:"kind"` // start, exit, restart
	Pid     int    `json:"pid"`
	Detail  string `json:"detail,omitempty"`
}

type agent struct {
	mu     sync.Mutex
	svcs   map[string]*service
	events []lifecycleEvent
}

func (a *agent) event(svc, kind string, pid int, detail string) {
	a.mu.Lock()
	a.events = append(a.events, lifecycleEvent{time.Now().UnixMilli(), svc, kind, pid, detail})
	a.mu.Unlock()
}

func main() {
	// Helper mode: idnode re-exec'd to run a clock injection in a separate
	// process (see clock.go). Handled before flag parsing and the HTTP server.
	if len(os.Args) > 1 && os.Args[1] == clockHelperArg {
		clockHelperMain(os.Args[2:])
		return
	}
	flag.Parse()
    if *graderFile != "" {
        data, err := os.ReadFile(*graderFile)
        if err != nil {
            log.Fatal("unable to read grader credential")
        }
        *graderTok = strings.TrimSpace(string(data))
        if *graderTok == "" {
            log.Fatal("grader credential is empty")
        }
    }
	cred = parseRunAs(*runAs)
	if *cpuset != "" {
		if err := pinSelf(*cpuset); err != nil {
			log.Fatalf("cpuset: %v", err)
		}
	}
	for _, d := range []string{*dataDir, *tmpDir, *logDir} {
		if d != "" {
			os.MkdirAll(d, 0o755)
		}
	}
	a := &agent{svcs: map[string]*service{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/services", a.auth(a.create))
	mux.HandleFunc("GET /v1/services", a.auth(a.list))
	mux.HandleFunc("GET /v1/services/{name}", a.auth(a.get))
	mux.HandleFunc("DELETE /v1/services/{name}", a.auth(a.del))
	mux.HandleFunc("GET /v1/services/{name}/logs", a.auth(a.logs))
	mux.HandleFunc("GET /v1/node", a.auth(a.node))
	mux.HandleFunc("POST /grader/signal", a.graderAuth(a.signal))
	mux.HandleFunc("GET /grader/procstat", a.graderAuth(a.procstat))
	mux.HandleFunc("GET /grader/events", a.graderAuth(a.listEvents))
	mux.HandleFunc("POST /grader/restart", a.graderAuth(a.restart))
	mux.HandleFunc("POST /grader/clock", a.graderAuth(a.clockSet))
	mux.HandleFunc("GET /grader/clock", a.graderAuth(a.clockGet))
	// On SIGTERM/SIGINT the agent kills every service's process tree and exits,
	// so a grading run never leaves stray processes behind.
	sigc := make(chan os.Signal, 1)
	signal.Notify(sigc, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sigc
		a.mu.Lock()
		for _, s := range a.svcs {
			s.mu.Lock()
			s.stopping = true
			pid := s.pid
			s.mu.Unlock()
			for _, d := range descendants(pid) {
				syscall.Kill(d, syscall.SIGKILL)
			}
			syscall.Kill(-pid, syscall.SIGKILL)
		}
		a.mu.Unlock()
		os.Exit(0)
	}()
	log.Printf("idnode %s listening on %s", *name, *listen)
	log.Fatal(http.ListenAndServe(*listen, mux))
}

func pinSelf(spec string) error {
	var set unix.CPUSet
	set.Zero()
	for _, part := range strings.Split(spec, ",") {
		lo, hi, found := strings.Cut(part, "-")
		a, err := strconv.Atoi(lo)
		if err != nil {
			return err
		}
		b := a
		if found {
			if b, err = strconv.Atoi(hi); err != nil {
				return err
			}
		}
		for c := a; c <= b; c++ {
			set.Set(c)
		}
	}
	// Pin every thread of the agent so children inherit the set.
	tids, _ := os.ReadDir("/proc/self/task")
	for _, t := range tids {
		tid, _ := strconv.Atoi(t.Name())
		unix.SchedSetaffinity(tid, &set)
	}
	return unix.SchedSetaffinity(0, &set)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func (a *agent) auth(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if got == "" || (got != *token && got != *deployTok) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		h(w, r)
	}
}

func (a *agent) graderAuth(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if *graderTok == "" || r.Header.Get("Authorization") != "Bearer "+*graderTok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		h(w, r)
	}
}

func (a *agent) create(w http.ResponseWriter, r *http.Request) {
	var s service
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&s); err != nil {
		http.Error(w, "bad JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	if !nameRe.MatchString(s.Name) || len(s.Command) == 0 {
		http.Error(w, "invalid name or empty command", http.StatusBadRequest)
		return
	}
	if s.Restart == "" {
		s.Restart = "never"
	}
	if s.Restart != "never" && s.Restart != "on-failure" {
		http.Error(w, "restart must be never or on-failure", http.StatusBadRequest)
		return
	}
	for _, k := range reservedEnv {
		if _, ok := s.Env[k]; ok {
			http.Error(w, "reserved environment variable "+k, http.StatusBadRequest)
			return
		}
	}
	a.mu.Lock()
	if _, ok := a.svcs[s.Name]; ok {
		a.mu.Unlock()
		http.Error(w, "service exists", http.StatusConflict)
		return
	}
	svc := &service{Name: s.Name, Command: s.Command, Env: s.Env, Restart: s.Restart, done: make(chan struct{})}
	a.svcs[s.Name] = svc
	a.mu.Unlock()
	if err := a.start(svc); err != nil {
		a.mu.Lock()
		delete(a.svcs, s.Name)
		a.mu.Unlock()
		http.Error(w, "start failed: "+err.Error(), http.StatusBadRequest)
		return
	}
	go a.supervise(svc)
	writeJSON(w, http.StatusCreated, svc.view())
}

func (a *agent) env(s *service) []string {
	e := []string{
		"PATH=/usr/local/bin:/usr/bin:/bin",
		"HOME=" + *tmpDir,
		"LANG=C.UTF-8",
		"TMPDIR=" + *tmpDir,
		"IDD_NODE=" + *name,
		"IDD_NODES_API=" + *nodesAPI,
		"IDD_NODE_TOKEN=" + *deployTok,
		"IDD_DATA_DIR=" + *dataDir,
		"IDD_APP_DIR=" + *appDir,
		"IDD_TMP_DIR=" + *tmpDir,
		"OTEL_EXPORTER_OTLP_ENDPOINT=" + *otlp,
	}
	// Only public runtime paths are inherited. Agent/grader credentials stay out of the service environment.
	for _, k := range []string{"LD_LIBRARY_PATH", "PYTHONPATH", "SIMTOK_LIB", "SIMTOK_VOCAB", "JAVA_HOME"} {
		if value := os.Getenv(k); value != "" {
			if _, supplied := s.Env[k]; !supplied {
				e = append(e, k+"="+value)
			}
		}
	}
	keys := make([]string, 0, len(s.Env))
	for k := range s.Env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		e = append(e, k+"="+s.Env[k])
	}
	return e
}

// cred is the identity services run under (--run-as); nil keeps the agent's own.
var cred *syscall.Credential

func parseRunAs(v string) *syscall.Credential {
	if v == "" {
		return nil
	}
	u, g, ok := strings.Cut(v, ":")
	uid, err1 := strconv.ParseUint(u, 10, 32)
	gid, err2 := strconv.ParseUint(g, 10, 32)
	if !ok || err1 != nil || err2 != nil {
		log.Fatalf("--run-as %q: want uid:gid", v)
	}
	return &syscall.Credential{Uid: uint32(uid), Gid: uint32(gid), Groups: []uint32{}}
}

func (a *agent) start(s *service) error {
	argv := append([]string(nil), s.Command...)
	if !filepath.IsAbs(argv[0]) && strings.Contains(argv[0], "/") {
		argv[0] = filepath.Join(*appDir, argv[0])
	}
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Dir = *appDir
	cmd.Env = a.env(s)
	lf, err := os.OpenFile(filepath.Join(*logDir, s.Name+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	cmd.Stdout, cmd.Stderr = lf, lf
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if cred != nil {
		// Changing from uid 0 to a non-zero uid clears the permitted and effective capability sets,
		// so the service runs without capabilities.
		cmd.SysProcAttr.Credential = cred
	}
	if err := cmd.Start(); err != nil {
		lf.Close()
		return err
	}
	lf.Close() // the child holds its own descriptor
	s.mu.Lock()
	s.cmd = cmd
	s.pid = cmd.Process.Pid
	s.state = "running"
	s.exitCode = nil
	s.startedAt = time.Now().UnixMilli()
	s.mu.Unlock()
	a.event(s.Name, "start", cmd.Process.Pid, "")
	// If a clock offset is in effect, re-apply it to this (re)started service;
	// a short retry loop covers a wrapper that execs the real server.
	clk.onStart(s)
	return nil
}

func (a *agent) supervise(s *service) {
	defer close(s.done)
	for {
		s.mu.Lock()
		cmd := s.cmd
		s.mu.Unlock()
		err := cmd.Wait()
		code := cmd.ProcessState.ExitCode()
		signaled := false
		if ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			signaled = true
		}
		detail := fmt.Sprintf("exit_code=%d", code)
		if signaled {
			detail = "signal=" + cmd.ProcessState.Sys().(syscall.WaitStatus).Signal().String()
		}
		_ = err
		a.event(s.Name, "exit", cmd.Process.Pid, detail)
		// Kill whatever the process group left behind.
		syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		s.mu.Lock()
		s.exitCode = &code
		failed := code != 0 || signaled
		if s.stopping || !failed {
			s.state = "exited"
			s.mu.Unlock()
			return
		}
		if s.Restart != "on-failure" {
			s.state = "failed"
			s.mu.Unlock()
			return
		}
		s.state = "backoff"
		s.mu.Unlock()
		time.Sleep(time.Second)
		s.mu.Lock()
		if s.stopping {
			s.state = "exited"
			s.mu.Unlock()
			return
		}
		s.restarts++
		s.mu.Unlock()
		if err := a.start(s); err != nil {
			s.mu.Lock()
			s.state = "failed"
			s.mu.Unlock()
			return
		}
		a.event(s.Name, "restart", s.pid, "")
	}
}

func (a *agent) lookup(w http.ResponseWriter, r *http.Request) *service {
	a.mu.Lock()
	s := a.svcs[r.PathValue("name")]
	a.mu.Unlock()
	if s == nil {
		http.Error(w, "no such service", http.StatusNotFound)
	}
	return s
}

func (a *agent) list(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	names := make([]string, 0, len(a.svcs))
	for n := range a.svcs {
		names = append(names, n)
	}
	a.mu.Unlock()
	sort.Strings(names)
	out := []svcView{}
	for _, n := range names {
		a.mu.Lock()
		s := a.svcs[n]
		a.mu.Unlock()
		if s != nil {
			out = append(out, s.view())
		}
	}
	writeJSON(w, 200, out)
}

func (a *agent) get(w http.ResponseWriter, r *http.Request) {
	if s := a.lookup(w, r); s != nil {
		writeJSON(w, 200, s.view())
	}
}

func (a *agent) del(w http.ResponseWriter, r *http.Request) {
	s := a.lookup(w, r)
	if s == nil {
		return
	}
	grace := 10000
	if g := r.URL.Query().Get("grace_ms"); g != "" {
		if v, err := strconv.Atoi(g); err == nil && v >= 0 {
			grace = min(v, 60000)
		}
	}
	s.mu.Lock()
	s.stopping = true
	pid := s.pid
	running := s.state == "running"
	s.mu.Unlock()
	if running {
		syscall.Kill(-pid, syscall.SIGTERM)
		select {
		case <-s.done:
		case <-time.After(time.Duration(grace) * time.Millisecond):
			syscall.Kill(-pid, syscall.SIGKILL)
			<-s.done
		}
	} else {
		select {
		case <-s.done:
		case <-time.After(2 * time.Second):
		}
	}
	a.mu.Lock()
	delete(a.svcs, s.Name)
	a.mu.Unlock()
	writeJSON(w, 200, s.view())
}

func (a *agent) logs(w http.ResponseWriter, r *http.Request) {
	s := a.lookup(w, r)
	if s == nil {
		return
	}
	n := 200
	if t := r.URL.Query().Get("tail"); t != "" {
		if v, err := strconv.Atoi(t); err == nil && v > 0 {
			n = v
		}
	}
	b, _ := os.ReadFile(filepath.Join(*logDir, s.Name+".log"))
	lines := bytes.Split(bytes.TrimRight(b, "\n"), []byte("\n"))
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	w.Header().Set("Content-Type", "text/plain")
	w.Write(append(bytes.Join(lines, []byte("\n")), '\n'))
}

func (a *agent) node(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{"name": *name, "address": *address, "cpus": *cpus, "mem_mb": *memMB,
		"data_dir": *dataDir, "tmp_dir": *tmpDir})
}

// ---------------------------------------------------------------- grader-only

var signals = map[string]syscall.Signal{"TERM": syscall.SIGTERM, "KILL": syscall.SIGKILL,
	"STOP": syscall.SIGSTOP, "CONT": syscall.SIGCONT, "INT": syscall.SIGINT}

func (a *agent) signal(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name   string `json:"name"`
		Signal string `json:"signal"`
		Group  bool   `json:"group"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	sig, ok := signals[req.Signal]
	if !ok {
		http.Error(w, "unknown signal", 400)
		return
	}
	a.mu.Lock()
	s := a.svcs[req.Name]
	a.mu.Unlock()
	if s == nil {
		http.Error(w, "no such service", 404)
		return
	}
	s.mu.Lock()
	pid := s.pid
	s.mu.Unlock()
	target := pid
	if req.Group {
		target = -pid
		// Also reach descendants that left the group.
		for _, d := range descendants(pid) {
			syscall.Kill(d, sig)
		}
	}
	if err := syscall.Kill(target, sig); err != nil {
		http.Error(w, err.Error(), 409)
		return
	}
	a.event(req.Name, "signal", pid, req.Signal)
	writeJSON(w, 200, map[string]any{"pid": pid, "signal": req.Signal, "time_ms": time.Now().UnixMilli()})
}

// restart starts a stopped service again with the same command and
// environment (after a crash or a simulated power loss).
func (a *agent) restart(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name string `json:"name"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	a.mu.Lock()
	s := a.svcs[req.Name]
	a.mu.Unlock()
	if s == nil {
		http.Error(w, "no such service", 404)
		return
	}
	select {
	case <-s.done:
	default:
		http.Error(w, "service is still supervised (running or in backoff)", 409)
		return
	}
	s.mu.Lock()
	s.stopping = false
	s.done = make(chan struct{})
	s.restarts++
	s.mu.Unlock()
	if err := a.start(s); err != nil {
		close(s.done)
		http.Error(w, "start failed: "+err.Error(), 500)
		return
	}
	go a.supervise(s)
	a.event(s.Name, "restart", s.pid, "grader")
	writeJSON(w, 200, s.view())
}

func (a *agent) listEvents(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	ev := append([]lifecycleEvent(nil), a.events...)
	a.mu.Unlock()
	writeJSON(w, 200, ev)
}

type procInfo struct {
	Pids     []int  `json:"pids"`
	RSSBytes int64  `json:"rss_bytes"`
	FDs      int    `json:"fds"`
	State    string `json:"state"`
	Pid      int    `json:"pid"`
	Restarts int    `json:"restarts"`
}

func (a *agent) procstat(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	svcs := make([]*service, 0, len(a.svcs))
	for _, s := range a.svcs {
		svcs = append(svcs, s)
	}
	a.mu.Unlock()
	out := map[string]procInfo{}
	var totalRSS int64
	totalFDs := 0
	page := int64(os.Getpagesize())
	for _, s := range svcs {
		v := s.view()
		pi := procInfo{State: v.State, Pid: v.Pid, Restarts: v.Restarts}
		if v.State == "running" {
			pids := append([]int{v.Pid}, descendants(v.Pid)...)
			for _, p := range pids {
				if b, err := os.ReadFile(fmt.Sprintf("/proc/%d/statm", p)); err == nil {
					f := strings.Fields(string(b))
					if len(f) > 1 {
						n, _ := strconv.ParseInt(f[1], 10, 64)
						pi.RSSBytes += n * page
					}
				}
				if ents, err := os.ReadDir(fmt.Sprintf("/proc/%d/fd", p)); err == nil {
					pi.FDs += len(ents)
				}
				pi.Pids = append(pi.Pids, p)
			}
		}
		totalRSS += pi.RSSBytes
		totalFDs += pi.FDs
		out[s.Name] = pi
	}
	writeJSON(w, 200, map[string]any{"services": out, "total_rss_bytes": totalRSS, "total_fds": totalFDs,
		"time_ms": time.Now().UnixMilli()})
}

// descendants returns all descendant pids of pid (from /proc/*/stat).
func descendants(pid int) []int {
	children := map[int][]int{}
	ents, _ := os.ReadDir("/proc")
	for _, e := range ents {
		p, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		b, err := os.ReadFile("/proc/" + e.Name() + "/stat")
		if err != nil {
			continue
		}
		// pid (comm) state ppid ...; comm may contain spaces and parens.
		i := bytes.LastIndexByte(b, ')')
		if i < 0 {
			continue
		}
		f := strings.Fields(string(b[i+1:]))
		if len(f) < 2 {
			continue
		}
		pp, _ := strconv.Atoi(f[1])
		children[pp] = append(children[pp], p)
	}
	var out []int
	q := []int{pid}
	for len(q) > 0 {
		x := q[0]
		q = q[1:]
		for _, c := range children[x] {
			out = append(out, c)
			q = append(q, c)
		}
	}
	return out
}
