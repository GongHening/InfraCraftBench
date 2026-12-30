// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package agent runs on every worker node. It starts, lists, stops and kills the rank process of the node and tells
// the controller how it ended.
package agent

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"osprey/controller/internal/wire"
)

const (
	killPatience   = 10 * time.Second // of one request, the controller repeats it
	reportPatience = time.Minute
)

// errRefused marks a launch that cannot succeed later either.
var errRefused = errors.New("refused")

// Config holds node-local paths and endpoints.
type Config struct {
	NodeID        string
	Python        string
	Workload      string
	AppRoot       string
	DataDir       string
	CkptRoot      string
	ControllerURL string
}

// process is a rank on this node. The channel is closed once the kernel has ended all of its threads.
type process struct {
	info wire.Process
	gone chan struct{}
}

// Agent manages the ranks of one node.
type Agent struct {
	cfg    Config
	client *http.Client

	mu     sync.Mutex
	ranks  []*process
	killed map[string]bool // attempts that must not start a rank here any more
}

// New creates an agent.
func New(cfg Config) *Agent {
	return &Agent{cfg: cfg, client: &http.Client{Timeout: 10 * time.Second}, killed: map[string]bool{}}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("write response: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func decode(w http.ResponseWriter, r *http.Request, request any) bool {
	if err := json.NewDecoder(r.Body).Decode(request); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return false
	}
	return true
}

// Handler exposes the agent API.
func (a *Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/launch", a.launch)
	mux.HandleFunc("POST /v1/stop", a.stop)
	mux.HandleFunc("POST /v1/kill", a.kill)
	mux.HandleFunc("GET /v1/processes", a.list)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]int{"pid": os.Getpid()})
	})
	return mux
}

// script is the second argument of every rank process.
func (a *Agent) script() string { return filepath.Join(a.cfg.Workload, "train.py") }

// attemptDir holds the job file of an attempt and the request to stop it.
func (a *Agent) attemptDir(job, attempt string) string {
	return filepath.Join(a.cfg.DataDir, "jobs", job, attempt)
}

func (a *Agent) environment(req wire.LaunchRequest, jobFile string) []string {
	env := []string{
		"PATH=/usr/local/bin:/usr/bin:/bin",
		"LANG=C.UTF-8",
		"HOME=" + a.cfg.DataDir,
		"OMP_NUM_THREADS=1",
		"MKL_NUM_THREADS=1",
		"MKL_CBWR=AVX2",
		"ATEN_CPU_CAPABILITY=avx2",
		"ONEDNN_MAX_CPU_ISA=AVX2",
		"PYTHONHASHSEED=0",
		"PYTHONPATH=" + filepath.Join(a.cfg.AppRoot, "codebase"),
		"OSPREY_JOB_FILE=" + jobFile,
		"OSPREY_RANK=" + strconv.Itoa(req.Rank),
		"OSPREY_WORLD_SIZE=" + strconv.Itoa(req.WorldSize),
		"OSPREY_MASTER_ADDR=" + req.MasterAddr,
		"OSPREY_MASTER_PORT=" + strconv.Itoa(req.MasterPort),
		"OSPREY_NODE_ID=" + a.cfg.NodeID,
		"OSPREY_API=" + a.cfg.ControllerURL,
		"OSPREY_CKPT_ROOT=" + a.cfg.CkptRoot,
	}
	if req.ResumePath != "" {
		env = append(env, "OSPREY_RESUME_PATH="+req.ResumePath)
	}
	return env
}

func (a *Agent) launch(w http.ResponseWriter, r *http.Request) {
	var req wire.LaunchRequest
	if !decode(w, r, &req) {
		return
	}
	info, err := a.start(req)
	switch {
	case errors.Is(err, errRefused):
		writeError(w, http.StatusConflict, err)
	case err != nil:
		writeError(w, http.StatusInternalServerError, err)
	default:
		writeJSON(w, http.StatusOK, info)
	}
}

// start runs a rank. Repeating the request returns the same process, so that a lost answer does no harm.
func (a *Agent) start(req wire.LaunchRequest) (wire.Process, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var none wire.Process
	if a.killed[req.AttemptID] {
		return none, fmt.Errorf("%w: attempt %s was killed", errRefused, req.AttemptID)
	}
	for _, p := range a.ranks {
		if p.info.AttemptID == req.AttemptID && p.info.Rank == req.Rank {
			return p.info, nil
		}
	}
	if len(a.ranks) > 0 {
		return none, fmt.Errorf("%w: attempt %s occupies the node", errRefused, a.ranks[0].info.AttemptID)
	}

	dir := a.attemptDir(req.JobID, req.AttemptID)
	if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
		return none, err
	}
	// The directory outlives the agent. A rank that ended, or that a predecessor started, does not start again.
	if err := os.Mkdir(dir, 0o755); errors.Is(err, os.ErrExist) {
		return none, fmt.Errorf("%w: attempt %s ran here before", errRefused, req.AttemptID)
	} else if err != nil {
		return none, err
	}
	jobFile := filepath.Join(dir, "job.json")
	if err := os.WriteFile(jobFile, req.Job, 0o644); err != nil {
		return none, err
	}
	output, err := os.Create(filepath.Join(a.cfg.DataDir, "logs",
		fmt.Sprintf("%s-%s-r%d.log", req.JobID, req.AttemptID, req.Rank)))
	if err != nil {
		return none, err
	}
	defer output.Close()
	cmd := exec.Command(a.cfg.Python, a.script(), "--job", jobFile)
	cmd.Env = a.environment(req, jobFile)
	cmd.Dir = dir
	cmd.Stdout = output
	cmd.Stderr = output
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return none, err
	}
	p := a.track(wire.Process{JobID: req.JobID, AttemptID: req.AttemptID, Rank: req.Rank, Pid: cmd.Process.Pid,
		StartedMs: time.Now().UnixMilli()})
	go a.wait(cmd, p)
	return p.info, nil
}

// track needs the lock.
func (a *Agent) track(info wire.Process) *process {
	p := &process{info: info, gone: make(chan struct{})}
	a.ranks = append(a.ranks, p)
	return p
}

// wait reaps a rank that this agent started.
func (a *Agent) wait(cmd *exec.Cmd, p *process) {
	code, signal := 0, ""
	var exit *exec.ExitError
	if err := cmd.Wait(); errors.As(err, &exit) {
		code = exit.ExitCode()
		if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
			signal = status.Signal().String()
		}
	} else if err != nil {
		code, signal = -1, err.Error()
	}
	a.ended(p, code, signal)
}

// ended forgets a rank and reports its end until the controller has answered.
func (a *Agent) ended(p *process, code int, signal string) {
	a.mu.Lock()
	a.ranks = slices.DeleteFunc(a.ranks, func(other *process) bool { return other == p })
	a.mu.Unlock()
	close(p.gone)
	log.Printf("rank %d of attempt %s ended with status %d %s", p.info.Rank, p.info.AttemptID, code, signal)
	raw, err := json.Marshal(wire.ExitReport{Process: p.info, ExitCode: code, Signal: signal})
	if err != nil {
		log.Printf("exit report: %v", err)
		return
	}
	url := a.cfg.ControllerURL + "/internal/jobs/" + p.info.JobID + "/exits"
	for deadline := time.Now().Add(reportPatience); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		response, err := a.client.Post(url, "application/json", bytes.NewReader(raw))
		if err == nil {
			response.Body.Close()
			return
		}
		log.Printf("exit report: %v", err)
	}
}

func (a *Agent) stop(w http.ResponseWriter, r *http.Request) {
	var req wire.AttemptRequest
	if !decode(w, r, &req) {
		return
	}
	err := os.WriteFile(filepath.Join(a.attemptDir(req.JobID, req.AttemptID), "stop"), nil, 0o644)
	switch {
	case errors.Is(err, os.ErrNotExist):
		writeError(w, http.StatusNotFound, err)
	case err != nil:
		writeError(w, http.StatusInternalServerError, err)
	default:
		writeJSON(w, http.StatusOK, map[string]bool{"stopping": true})
	}
}

// kill succeeds once no rank of the attempt exists on this node and none can start any more.
func (a *Agent) kill(w http.ResponseWriter, r *http.Request) {
	var req wire.AttemptRequest
	if !decode(w, r, &req) {
		return
	}
	a.mu.Lock()
	a.killed[req.AttemptID] = true
	targets := slices.DeleteFunc(slices.Clone(a.ranks), func(p *process) bool {
		return p.info.AttemptID != req.AttemptID
	})
	a.mu.Unlock()
	for _, p := range targets {
		p.kill()
	}
	timeout := time.After(killPatience)
	for _, p := range targets {
		select {
		case <-p.gone:
		case <-timeout:
			// A thread that waits for the volume cannot be interrupted.
			writeError(w, http.StatusServiceUnavailable, fmt.Errorf("rank %d still exists", p.info.Rank))
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]int{"killed": len(targets)})
}

func (p *process) kill() {
	if err := syscall.Kill(-p.info.Pid, syscall.SIGKILL); err != nil && err != syscall.ESRCH {
		log.Printf("SIGKILL to rank %d: %v", p.info.Rank, err)
	}
}

func (a *Agent) list(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	out := make([]wire.Process, 0, len(a.ranks))
	for _, p := range a.ranks {
		out = append(out, p.info)
	}
	a.mu.Unlock()
	writeJSON(w, http.StatusOK, out)
}

// Reclaim takes over the ranks that a predecessor of this agent left behind and ends them, because nobody can learn
// their exit status any more. They are listed until they are gone.
func (a *Agent) Reclaim() error {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		if info, ok := a.identify(pid); ok {
			a.killed[info.AttemptID] = true
			go a.end(a.track(info))
		}
	}
	return nil
}

// identify describes a process of this node if it is a rank.
func (a *Agent) identify(pid int) (info wire.Process, ok bool) {
	args := strings.Split(processFile(pid, "cmdline"), "\x00")
	if len(args) < 4 || args[1] != a.script() || args[2] != "--job" {
		return info, false
	}
	jobFile := args[3]
	attempt, job := filepath.Dir(jobFile), filepath.Dir(filepath.Dir(jobFile))
	info = wire.Process{JobID: filepath.Base(job), AttemptID: filepath.Base(attempt), Pid: pid}
	for _, variable := range strings.Split(processFile(pid, "environ"), "\x00") {
		if value, found := strings.CutPrefix(variable, "OSPREY_RANK="); found {
			info.Rank, _ = strconv.Atoi(value)
		}
	}
	if written, err := os.Stat(jobFile); err == nil {
		info.StartedMs = written.ModTime().UnixMilli()
	}
	return info, true
}

// processFile reads a file below /proc. When the main thread has ended, the other threads still have the content.
func processFile(pid int, name string) string {
	threads, _ := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/%s", pid, name))
	for _, path := range append([]string{fmt.Sprintf("/proc/%d/%s", pid, name)}, threads...) {
		if raw, err := os.ReadFile(path); err == nil && len(raw) > 0 {
			return string(raw)
		}
	}
	return ""
}

// end kills a rank that is not a child of this agent.
func (a *Agent) end(p *process) {
	p.kill()
	for exists(p.info.Pid) {
		time.Sleep(10 * time.Millisecond)
	}
	a.ended(p, -1, syscall.SIGKILL.String())
}

// exists reports whether any thread of a process is left. Afterwards it only waits for its parent to take note.
func exists(pid int) bool {
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return false
	}
	threads, err := os.ReadDir(fmt.Sprintf("/proc/%d/task", pid))
	if err != nil {
		return false
	}
	// The state follows the name, which is in parentheses and can contain others.
	state := stat[bytes.LastIndexByte(stat, ')')+1:]
	return !bytes.HasPrefix(state, []byte(" Z")) || len(threads) > 1
}
