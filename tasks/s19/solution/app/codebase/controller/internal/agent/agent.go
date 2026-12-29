// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package agent implements the per-worker node agent: it starts and stops stage
// processes and their watchdog sidecars and relays observations to the controller.
package agent

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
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
	done      chan struct{}
}

// Agent supervises the stage processes of one worker node.
type Agent struct {
	cfg    Config
	client *http.Client

	launchMu sync.Mutex
	launches map[string]int
	fenced   map[string]bool
	mu       sync.Mutex
	procs    map[string]*stageProc
}

// New returns an agent with defaults applied.
func New(cfg Config) *Agent {
	if cfg.HangThreshold == 0 {
		cfg.HangThreshold = 30 * time.Second
	}
	if cfg.StallTimeout == 0 {
		cfg.StallTimeout = 30 * time.Second
	}
	return &Agent{cfg: cfg, client: &http.Client{Timeout: 2 * time.Second}, procs: map[string]*stageProc{}, launches: map[string]int{}, fenced: map[string]bool{}}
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
	a.launchMu.Lock()
	defer a.launchMu.Unlock()
	key := req.JobID + "/" + req.AttemptID
	if a.fenced[key] {
		httpError(w, http.StatusConflict, fmt.Errorf("attempt fenced"))
		return
	}
	key += "/stage/" + strconv.Itoa(req.Stage)
	// A retry of a replacement names the same failed process, including
	// when the controller lost the first launch response. An ordinary
	// request can never acquire a fresh slot by replaying the attempt ID.
	if req.ReplacesPID != 0 {
		if a.launches[key] != req.ReplacesPID {
			httpError(w, http.StatusConflict, fmt.Errorf("unknown replacement target"))
			return
		}
		key += "/replacement/" + strconv.Itoa(req.ReplacesPID)
	}
	if pid, exists := a.launches[key]; exists {
		writeJSON(w, http.StatusOK, agentapi.LaunchResponse{PID: pid, NodeID: a.cfg.NodeID, Started: false})
		return
	}
	a.mu.Lock()
	busy := len(a.procs) != 0
	a.mu.Unlock()
	if busy {
		httpError(w, http.StatusConflict, fmt.Errorf("stage slot occupied"))
		return
	}
	proc, err := a.launch(req)
	if err != nil {
		httpError(w, http.StatusInternalServerError, err)
		return
	}
	a.launches[key] = proc.cmd.Process.Pid
	writeJSON(w, http.StatusOK, agentapi.LaunchResponse{PID: proc.cmd.Process.Pid, NodeID: a.cfg.NodeID, Started: true})
}

func (a *Agent) handleKill(w http.ResponseWriter, r *http.Request) {
	var req agentapi.KillRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, err)
		return
	}
	a.launchMu.Lock()
	defer a.launchMu.Unlock()
	a.fenced[req.JobID+"/"+req.AttemptID] = true
	a.mu.Lock()
	proc, ok := a.procs[procKey(req.JobID, req.Stage)]
	a.mu.Unlock()
	if !ok || proc.attemptID != req.AttemptID {
		writeJSON(w, http.StatusOK, map[string]any{"killed": false})
		return
	}
	sig := syscall.SIGTERM
	if req.Signal != 0 {
		sig = syscall.Signal(req.Signal)
	}
	if err := syscall.Kill(-proc.cmd.Process.Pid, sig); err != nil && err != syscall.ESRCH {
		httpError(w, http.StatusInternalServerError, err)
		return
	}
	select {
	case <-proc.done:
	case <-r.Context().Done():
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
	a.mu.Lock()
	proc := a.procs[procKey(rep.Job, rep.Stage)]
	a.mu.Unlock()
	if proc == nil || proc.cmd.Process.Pid != rep.PID {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if rep.State == "stalled" && time.Duration(rep.StalledForMs)*time.Millisecond >= a.cfg.HangThreshold {
		report := agentapi.StageReport{Kind: agentapi.ReportHung, JobID: rep.Job, AttemptID: proc.attemptID,
			Stage: rep.Stage, PID: rep.PID, StalledForMs: rep.StalledForMs}
		status, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", rep.PID))
		if strings.Contains(string(status), "State:\tT") {
			report.Reason = "process_frozen"
		} else {
			workers := a.cfg.Topology.Workers()
			for _, peer := range []int{rep.Stage - 1, rep.Stage + 1} {
				if peer < 0 || peer >= len(workers) {
					continue
				}
				url := fmt.Sprintf("http://%s:%d/healthz", workers[peer].Address, agentapi.AgentPort)
				resp, err := a.client.Get(url)
				if err == nil {
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					continue
				}
				report.Reason = "link_stall"
				if peer < rep.Stage {
					report.Link = []int{peer, rep.Stage}
				} else {
					report.Link = []int{rep.Stage, peer}
				}
				break
			}
		}
		if report.Reason != "" {
			a.report(report)
		}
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
	deadline := time.Now().Add(65 * time.Second)
	for {
		resp, postErr := a.client.Post(a.cfg.Topology.ControllerAPI+"/internal/v1/reports", "application/json", bytes.NewReader(data))
		if postErr == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusNoContent {
				return
			}
		}
		if r.Kind != agentapi.ReportExited || time.Now().After(deadline) {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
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
