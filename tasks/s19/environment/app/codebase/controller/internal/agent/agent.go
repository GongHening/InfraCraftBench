// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package agent implements the per-worker node agent: it starts and stops stage
// processes and their watchdog sidecars and relays observations to the controller.
package agent

import (
	"bytes"
	"encoding/json"
	"log"
	"net/http"
	"os/exec"
	"strconv"
	"sync"
	"syscall"
	"time"

	"heron/internal/agentapi"
	"heron/internal/topology"
)

// Config configures an agent.
type Config struct {
	NodeID        string
	StateDir      string
	Topology      *topology.Topology
	TrainerDir    string
	WatchdogBin   string
	HangThreshold time.Duration
	StallTimeout  time.Duration
}

type stageProc struct {
	jobID     string
	attemptID string
	stage     int
	cmd       *exec.Cmd
	watchdog  *exec.Cmd
	started   time.Time
}

// Agent supervises the stage processes of one worker node.
type Agent struct {
	cfg    Config
	client *http.Client

	mu    sync.Mutex
	procs map[string]*stageProc
}

// New returns an agent with defaults applied.
func New(cfg Config) *Agent {
	if cfg.HangThreshold == 0 {
		cfg.HangThreshold = 30 * time.Second
	}
	if cfg.StallTimeout == 0 {
		cfg.StallTimeout = 30 * time.Second
	}
	return &Agent{cfg: cfg, client: &http.Client{Timeout: 2 * time.Second}, procs: map[string]*stageProc{}}
}

func procKey(jobID string, stage int) string {
	return jobID + "/" + strconv.Itoa(stage)
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func httpError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

// Handler returns the agent's HTTP API.
func (a *Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/launch", a.handleLaunch)
	mux.HandleFunc("POST /v1/kill", a.handleKill)
	mux.HandleFunc("GET /v1/status", a.handleStatus)
	mux.HandleFunc("POST /v1/watchdog", a.handleWatchdog)
	mux.HandleFunc("POST /v1/stage-metrics", a.handleStageMetrics)
	mux.HandleFunc("GET /healthz", a.handleHealth)
	mux.HandleFunc("GET /readyz", a.handleHealth)
	return mux
}

func (a *Agent) handleLaunch(w http.ResponseWriter, r *http.Request) {
	var req agentapi.LaunchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, err)
		return
	}
	proc, err := a.launch(req)
	if err != nil {
		httpError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, agentapi.LaunchResponse{PID: proc.cmd.Process.Pid, NodeID: a.cfg.NodeID, Started: true})
}

func (a *Agent) handleKill(w http.ResponseWriter, r *http.Request) {
	var req agentapi.KillRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, err)
		return
	}
	a.mu.Lock()
	proc, ok := a.procs[procKey(req.JobID, req.Stage)]
	a.mu.Unlock()
	if !ok {
		writeJSON(w, http.StatusOK, map[string]any{"killed": false})
		return
	}
	sig := syscall.SIGTERM
	if req.Signal != 0 {
		sig = syscall.Signal(req.Signal)
	}
	if err := syscall.Kill(-proc.cmd.Process.Pid, sig); err != nil {
		httpError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"killed": true, "pid": proc.cmd.Process.Pid})
}

func (a *Agent) handleStatus(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]map[string]any, 0, len(a.procs))
	for _, proc := range a.procs {
		out = append(out, map[string]any{"job_id": proc.jobID, "attempt_id": proc.attemptID, "stage": proc.stage,
			"pid": proc.cmd.Process.Pid, "started_unix_ms": proc.started.UnixMilli()})
	}
	writeJSON(w, http.StatusOK, map[string]any{"node_id": a.cfg.NodeID, "stages": out})
}

func (a *Agent) handleWatchdog(w http.ResponseWriter, r *http.Request) {
	var rep agentapi.WatchdogReport
	if err := json.NewDecoder(r.Body).Decode(&rep); err != nil {
		httpError(w, http.StatusBadRequest, err)
		return
	}
	stalled := time.Duration(rep.StalledForMs)
	if stalled >= a.cfg.HangThreshold {
		a.mu.Lock()
		proc, ok := a.procs[procKey(rep.Job, rep.Stage)]
		a.mu.Unlock()
		attempt := ""
		if ok {
			attempt = proc.attemptID
		}
		log.Printf("watchdog: %s stage %d stalled for %s", rep.Job, rep.Stage, stalled)
		a.report(agentapi.StageReport{Kind: agentapi.ReportHung, JobID: rep.Job, AttemptID: attempt,
			Stage: rep.Stage, PID: rep.PID, StalledForMs: rep.StalledForMs})
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *Agent) handleStageMetrics(w http.ResponseWriter, r *http.Request) {
	var m agentapi.StageMetrics
	if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
		httpError(w, http.StatusBadRequest, err)
		return
	}
	a.report(agentapi.StageReport{Kind: agentapi.ReportMetrics, JobID: m.JobID, AttemptID: m.AttemptID,
		Stage: m.Stage, Step: m.Step, StepTimeMs: m.StepTimeMs, BusyMs: m.BusyMs, PeakRSSBytes: m.PeakRSSBytes,
		Loss: m.Loss})
	w.WriteHeader(http.StatusNoContent)
}

func (a *Agent) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// report forwards an observation to the controller (best effort).
func (a *Agent) report(r agentapi.StageReport) {
	r.NodeID = a.cfg.NodeID
	data, err := json.Marshal(r)
	if err != nil {
		log.Printf("encode report: %v", err)
		return
	}
	resp, err := a.client.Post(a.cfg.Topology.ControllerAPI+"/internal/v1/reports", "application/json",
		bytes.NewReader(data))
	if err != nil {
		log.Printf("report %s for %s stage %d lost: %v", r.Kind, r.JobID, r.Stage, err)
		return
	}
	resp.Body.Close()
}

// StopAll kills every stage process group and sidecar of this node.
func (a *Agent) StopAll() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, proc := range a.procs {
		_ = syscall.Kill(-proc.cmd.Process.Pid, syscall.SIGKILL)
		if proc.watchdog != nil && proc.watchdog.Process != nil {
			_ = proc.watchdog.Process.Kill()
		}
	}
}
