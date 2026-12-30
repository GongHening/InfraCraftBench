// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package agent implements the per-worker node agent: it starts and stops stage
// processes and their watchdog sidecars and relays observations to the controller.
package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os/exec"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"heron/internal/agentapi"
	"heron/internal/topology"
)

const (
	repeatInterval = 250 * time.Millisecond // of a report that the controller has not accepted
	probeTimeout   = 2 * time.Second
	probeTries     = 3
)

// Config configures an agent.
type Config struct {
	NodeID       string
	StateDir     string
	Topology     *topology.Topology
	TrainerDir   string
	WatchdogBin  string
	StallTimeout time.Duration // time without progress after which the reason is looked for
}

// launchID names one stage process that a controller can ask for.
type launchID struct {
	job         string
	attempt     int
	stage       int
	incarnation int
}

type stageProc struct {
	launchID
	attemptID string
	nodes     []string // worker of every stage of the attempt
	cmd       *exec.Cmd
	watchdog  *exec.Cmd
	started   time.Time
	done      chan struct{} // closed when the process has been reaped
	examining atomic.Bool   // an examination of a stall is running
}

func (p *stageProc) pid() int {
	return p.cmd.Process.Pid
}

// report prepares an observation of the process.
func (p *stageProc) report(kind string) agentapi.StageReport {
	return agentapi.StageReport{Kind: kind, JobID: p.job, AttemptID: p.attemptID, Stage: p.stage,
		Incarnation: p.incarnation, PID: p.pid()}
}

// Agent supervises the stage processes of one worker node.
type Agent struct {
	cfg    Config
	client *http.Client // to the controller
	prober *http.Client // to other agents, over a new connection each time

	// Requests can be repeated, overtake each other and arrive long after the
	// controller gave them up. What has been executed is therefore remembered
	// for good: the PID of every launch, and the newest attempt of each job
	// that was stopped.
	mu       sync.Mutex
	launched map[launchID]int
	fenced   map[string]int
	procs    map[int]*stageProc
}

// New returns an agent with defaults applied.
func New(cfg Config) *Agent {
	if cfg.StallTimeout == 0 {
		cfg.StallTimeout = 3 * time.Second
	}
	return &Agent{cfg: cfg, client: &http.Client{Timeout: 2 * time.Second},
		prober:   &http.Client{Timeout: probeTimeout, Transport: &http.Transport{DisableKeepAlives: true}},
		launched: map[launchID]int{}, fenced: map[string]int{}, procs: map[int]*stageProc{}}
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
	mux.HandleFunc("POST /v1/stop", a.handleStop)
	mux.HandleFunc("GET /v1/reach", a.handleReach)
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
	a.mu.Lock()
	defer a.mu.Unlock()
	id := launchID{job: req.JobID, attempt: req.Attempt, stage: req.Stage, incarnation: req.Incarnation}
	if pid, known := a.launched[id]; known {
		writeJSON(w, http.StatusOK, agentapi.LaunchResponse{PID: pid, NodeID: a.cfg.NodeID})
		return
	}
	if req.Attempt <= a.fenced[req.JobID] {
		httpError(w, http.StatusGone, fmt.Errorf("attempt %d of %s has been stopped", req.Attempt, req.JobID))
		return
	}
	if len(a.procs) > 0 {
		httpError(w, http.StatusConflict, errors.New("another stage process is still running"))
		return
	}
	proc, err := a.start(id, req)
	if err != nil {
		httpError(w, http.StatusInternalServerError, err)
		return
	}
	a.launched[id] = proc.pid()
	a.procs[proc.pid()] = proc
	writeJSON(w, http.StatusOK, agentapi.LaunchResponse{PID: proc.pid(), NodeID: a.cfg.NodeID, Started: true})
}

func (a *Agent) handleStop(w http.ResponseWriter, r *http.Request) {
	var req agentapi.StopRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, err)
		return
	}
	a.mu.Lock()
	a.fenced[req.JobID] = max(a.fenced[req.JobID], req.Attempt)
	var ending []*stageProc
	for _, proc := range a.procs {
		if proc.job == req.JobID && proc.attempt <= req.Attempt {
			proc.kill()
			ending = append(ending, proc)
		}
	}
	a.mu.Unlock()
	for _, proc := range ending {
		select {
		case <-proc.done:
		case <-r.Context().Done():
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *Agent) handleReach(w http.ResponseWriter, r *http.Request) {
	if err := a.reach(r.Context(), r.URL.Query().Get("node")); err != nil {
		httpError(w, http.StatusBadGateway, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *Agent) handleStatus(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]map[string]any, 0, len(a.procs))
	for pid, proc := range a.procs {
		out = append(out, map[string]any{"job_id": proc.job, "attempt_id": proc.attemptID, "stage": proc.stage,
			"incarnation": proc.incarnation, "pid": pid, "started_unix_ms": proc.started.UnixMilli()})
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
	proc := a.procs[rep.PID]
	a.mu.Unlock()
	if proc != nil && rep.State == "stalled" && proc.examining.CompareAndSwap(false, true) {
		go func() {
			defer proc.examining.Store(false)
			a.examine(proc)
		}()
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *Agent) handleStageMetrics(w http.ResponseWriter, r *http.Request) {
	var m agentapi.StageMetrics
	if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
		httpError(w, http.StatusBadRequest, err)
		return
	}
	a.send(agentapi.StageReport{Kind: agentapi.ReportMetrics, JobID: m.JobID, AttemptID: m.AttemptID, Stage: m.Stage,
		Step: m.Step, StepTimeMs: m.StepTimeMs, BusyMs: m.BusyMs, PeakRSSBytes: m.PeakRSSBytes})
	w.WriteHeader(http.StatusNoContent)
}

func (a *Agent) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// examine looks for the reason of a stall. Most stalls have none that matters:
// the stage computes for a long time, or waits for a peer that does. Only a
// neighbour whose node no longer answers explains one. sample reports a process
// that is frozen itself.
func (a *Agent) examine(proc *stageProc) {
	if status, err := readStatus(proc.pid()); err != nil || status.stopped {
		return
	}
	for _, peer := range []int{proc.stage - 1, proc.stage + 1} {
		if peer < 0 || peer >= len(proc.nodes) || !a.linkDown(proc.nodes[peer]) {
			continue
		}
		report := proc.report(agentapi.ReportHung)
		report.Reason = agentapi.ReasonLinkStall
		report.Link = []int{min(peer, proc.stage), max(peer, proc.stage)}
		a.send(report)
		return
	}
}

// linkDown reports whether several connections in a row to a node came to
// nothing. A refused connection is an answer, so the link carried it.
func (a *Agent) linkDown(nodeID string) bool {
	for try := 0; try < probeTries; try++ {
		err := a.reach(context.Background(), nodeID)
		if err == nil || errors.Is(err, syscall.ECONNREFUSED) {
			return false
		}
	}
	return true
}

// reach makes one request to the agent of another node.
func (a *Agent) reach(ctx context.Context, nodeID string) error {
	node, ok := a.cfg.Topology.Node(nodeID)
	if !ok {
		return fmt.Errorf("unknown node %q", nodeID)
	}
	target := fmt.Sprintf("http://%s:%d/healthz", node.Address, agentapi.AgentPort)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	resp, err := a.prober.Do(req)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// send makes one try to deliver a report and tells whether the controller has
// accepted it.
func (a *Agent) send(r agentapi.StageReport) bool {
	r.NodeID = a.cfg.NodeID
	data, err := json.Marshal(r)
	if err != nil {
		log.Printf("encode report: %v", err)
		return false
	}
	resp, err := a.client.Post(a.cfg.Topology.ControllerAPI+"/internal/v1/reports", "application/json",
		bytes.NewReader(data))
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode == http.StatusNoContent
}

// deliver repeats a report until the controller has accepted it, however long
// the controller is away: nobody else knows about the exit of a stage.
func (a *Agent) deliver(r agentapi.StageReport) {
	for !a.send(r) {
		time.Sleep(repeatInterval)
	}
}

// StopAll kills every stage process group and sidecar of this node.
func (a *Agent) StopAll() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, proc := range a.procs {
		proc.kill()
	}
}
