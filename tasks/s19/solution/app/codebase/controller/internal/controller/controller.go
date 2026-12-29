// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"heron/internal/agentapi"
	"heron/internal/events"
	"heron/internal/store"
	"heron/internal/topology"
	"log"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

const stages = 4

var errInvalidState = errors.New("job is in a terminal state")

type Config struct {
	StateDir                   string
	Topology                   *topology.Topology
	MasterPort                 int
	RestartDelay, AgentTimeout time.Duration
}
type Controller struct {
	cfg      Config
	jobs     *store.Store
	events   *events.Log
	launcher *Launcher
	metrics  *Metrics
	wake     chan struct{}
	mu       sync.Mutex
	ready    bool
	fencing  map[string]bool
}

func New(cfg Config) (*Controller, error) {
	if cfg.MasterPort == 0 {
		cfg.MasterPort = 29500
	}
	if cfg.RestartDelay == 0 {
		cfg.RestartDelay = 5 * time.Second
	}
	if cfg.AgentTimeout == 0 {
		cfg.AgentTimeout = 15 * time.Second
	}
	jobs, err := store.Open(filepath.Join(cfg.StateDir, "jobs.json"))
	if err != nil {
		return nil, err
	}
	history, err := events.OpenLog(filepath.Join(cfg.StateDir, "events"))
	if err != nil {
		return nil, err
	}
	return &Controller{cfg: cfg, jobs: jobs, events: history, launcher: NewLauncher(cfg.Topology, cfg.AgentTimeout), metrics: NewMetrics(), wake: make(chan struct{}, 1), fencing: map[string]bool{}}, nil
}
func (c *Controller) poke() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}
func (c *Controller) Recover() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, job := range c.jobs.List() {
		c.reconcileCatalog(job)
	}
	c.ready = true
}
func (c *Controller) Ready() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.ready }
func (c *Controller) Run(ctx context.Context) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		c.schedule()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-c.wake:
		}
	}
}
func (c *Controller) schedule() {
	c.mu.Lock()
	defer c.mu.Unlock()
	var pending *store.Job
	for _, job := range c.jobs.List() {
		c.reconcileCatalog(job)
		if job.State == store.Running {
			if job.Incident != "" && !c.fencing[job.ID] {
				c.fencing[job.ID] = true
				go c.recoverAttempt(job)
			}
			return
		}
		if job.State == store.Pending && pending == nil {
			j := job
			pending = &j
		}
	}
	if pending != nil {
		c.begin(*pending, false)
	}
}
func (c *Controller) begin(previous store.Job, automatic bool) {
	job, err := c.jobs.Update(previous.ID, func(j *store.Job) error {
		j.State = store.Running
		j.Attempt++
		j.AttemptID = fmt.Sprintf("%s-a%d", j.ID, j.Attempt)
		j.Placement = c.placement()
		j.StagesDone = nil
		j.ReplacedPID, j.ReplayStep = 0, 0
		if automatic {
			j.Restarts++
			j.LaunchTimes = append(j.LaunchTimes, time.Now().UnixMilli())
			j.Chain++
		}
		j.Incident = ""
		j.NotBefore = 0
		return nil
	})
	if err != nil {
		log.Print(err)
		return
	}
	var source any
	if step, ok := c.latestCheckpoint(job); ok {
		source = step
	}
	c.events.Append(job.ID, job.AttemptID, "attempt_started", map[string]any{"attempt": job.Attempt, "source_step": source, "automatic": automatic, "nodes": job.Placement, "reason": previous.Incident})
	go c.launchAll(job)
}
func (c *Controller) placement() map[string]string {
	out := map[string]string{}
	for s, node := range c.cfg.Topology.Workers() {
		if s < stages {
			out[strconv.Itoa(s)] = node.ID
		}
	}
	return out
}
func (c *Controller) launchRequest(job store.Job, stage, replaces int, raw json.RawMessage) agentapi.LaunchRequest {
	master, _ := c.cfg.Topology.Node(job.Placement["0"])
	offset := (job.Attempt - 1) % 20000
	if job.Spec.RecoveryMode == "local_stage" {
		// The original and reformed groups never share a TCPStore.
		offset = 2 * ((job.Attempt - 1) % 10000)
		if replaces != 0 {
			offset++
		}
	}
	return agentapi.LaunchRequest{
		JobID: job.ID, AttemptID: job.AttemptID, Stage: stage, Stages: stages, Spec: raw,
		MasterAddr: master.Address, MasterPort: c.cfg.MasterPort + offset,
		CkptRoot: c.cfg.Topology.CkptRoot, ReplacesPID: replaces,
	}
}
func (c *Controller) launchAll(job store.Job) {
	raw, err := json.Marshal(job.Spec.Normalized())
	if err != nil {
		return
	}
	for stage := 0; stage < stages; stage++ {
		go func(s int) {
			req := c.launchRequest(job, s, 0, raw)
			if _, err := c.launcher.Launch(context.Background(), job.Placement[strconv.Itoa(s)], req); err != nil {
				log.Printf("launch %s stage %d: %v", job.AttemptID, s, err)
				c.beginIncident(agentapi.StageReport{JobID: job.ID, AttemptID: job.AttemptID, Stage: s, NodeID: job.Placement[strconv.Itoa(s)], Reason: "node_lost"})
			}
		}(stage)
	}
}
func (c *Controller) killAll(job store.Job) error {
	if len(job.Placement) == 0 {
		return nil
	}
	results := make(chan error, len(job.Placement))
	for raw, node := range job.Placement {
		s, err := strconv.Atoi(raw)
		if err != nil {
			return err
		}
		go func(stage int, peer string) {
			results <- c.launcher.Kill(peer, agentapi.KillRequest{JobID: job.ID, AttemptID: job.AttemptID, Stage: stage, Signal: 9})
		}(s, node)
	}
	var first error
	for range job.Placement {
		if err := <-results; first == nil {
			first = err
		}
	}
	return first
}
func (c *Controller) HandleReport(r agentapi.StageReport) {
	switch r.Kind {
	case agentapi.ReportMetrics, "sample":
		c.metrics.Observe(r)
	case agentapi.ReportHung:
		c.beginIncident(r)
	case agentapi.ReportExited:
		if r.ExitCode == 0 && r.Signal == 0 {
			c.stageDone(r)
			return
		}
		// A broken peer connection may make another rank exit before the
		// killed process's wait status is delivered. Give signal reports priority.
		if r.Signal == 0 {
			time.AfterFunc(time.Second, func() { c.beginIncident(r) })
		} else {
			c.beginIncident(r)
		}
	}
}
func (c *Controller) stageDone(r agentapi.StageReport) {
	c.mu.Lock()
	defer c.mu.Unlock()
	job, err := c.jobs.Get(r.JobID)
	if err != nil || job.State != store.Running || job.AttemptID != r.AttemptID || job.Incident != "" {
		return
	}
	if job.StageDone(r.Stage) {
		return
	}
	job, err = c.jobs.Update(job.ID, func(j *store.Job) error { j.StagesDone = append(j.StagesDone, r.Stage); return nil })
	if err != nil || len(job.StagesDone) != stages {
		return
	}
	c.reconcileCatalog(job)
	step, ok := c.latestCheckpoint(job)
	if !ok || step != job.Spec.MaxSteps-1 {
		c.finish(job, store.Failed, "INTERNAL")
		return
	}
	c.finish(job, store.Succeeded, "")
}
func (c *Controller) finish(job store.Job, state store.State, reason string) {
	updated, err := c.jobs.Update(job.ID, func(j *store.Job) error { j.State = state; j.FailureReason = reason; j.Incident = ""; return nil })
	if err != nil {
		log.Print(err)
		return
	}
	typ := map[store.State]string{store.Succeeded: "job_succeeded", store.Failed: "job_failed", store.Cancelled: "job_cancelled"}[state]
	details := map[string]any{}
	if reason != "" {
		details["reason"] = reason
	}
	c.events.Append(job.ID, job.AttemptID, typ, details)
	c.reconcileCatalog(updated)
	c.poke()
}
func (c *Controller) beginIncident(r agentapi.StageReport) {
	c.mu.Lock()
	defer c.mu.Unlock()
	job, err := c.jobs.Get(r.JobID)
	if err != nil || job.State != store.Running || job.AttemptID != r.AttemptID {
		return
	}
	if job.Incident != "" || (job.ReplacedPID != 0 && r.PID == job.ReplacedPID && r.Stage == job.CauseStage) {
		return
	}
	typ := "worker_failed"
	reason := r.Reason
	if reason == "" {
		reason = "process_exit"
	}
	details := map[string]any{"stage": r.Stage, "node_id": r.NodeID, "reason": reason, "signal": r.Signal, "exit_code": r.ExitCode}
	if r.Kind == agentapi.ReportHung {
		typ = "hang_detected"
		affected := r.Link
		if reason == "process_frozen" {
			affected = []int{r.Stage}
		}
		details = map[string]any{"reason": reason, "stages": affected, "link": r.Link}
	}
	details["wait_for"] = c.metrics.waitFor(job, r)
	c.events.Append(job.ID, job.AttemptID, typ, details)
	step, replace := c.localCut(job, r)
	if _, err = c.jobs.Update(job.ID, func(j *store.Job) error {
		j.Incident, j.CauseStage = typ, r.Stage
		if replace {
			j.Incident = localIncident
			j.ReplacedPID, j.ReplayStep = r.PID, step
		}
		return nil
	}); err != nil {
		log.Print(err)
		return
	}
	c.poke()
}
func (c *Controller) recoverAttempt(job store.Job) {
	defer func() { c.mu.Lock(); delete(c.fencing, job.ID); c.mu.Unlock(); c.poke() }()
	if job.Incident == localIncident {
		if err := c.replaceStage(job); err != nil {
			log.Printf("replacing stage %d of %s: %v", job.CauseStage, job.AttemptID, err)
			time.Sleep(250 * time.Millisecond)
		}
		return
	}
	if err := c.killAll(job); err != nil {
		log.Printf("fencing %s: %v", job.AttemptID, err)
		return
	}
	c.mu.Lock()
	current, err := c.jobs.Get(job.ID)
	if err != nil || current.State != store.Running || current.AttemptID != job.AttemptID {
		c.mu.Unlock()
		return
	}
	history, _ := c.events.Page(job.ID, 0, 1<<30)
	fenced := false
	for _, event := range history {
		if event.Type == "attempt_fenced" && event.AttemptID != nil && *event.AttemptID == job.AttemptID {
			fenced = true
		}
	}
	if !fenced {
		c.events.Append(job.ID, job.AttemptID, "attempt_fenced", map[string]any{"reason": job.Incident})
		if job.Incident == "worker_failed" {
			for stage := 0; stage < stages; stage++ {
				if stage != job.CauseStage {
					c.events.Append(job.ID, job.AttemptID, "peer_aborted", map[string]any{"stage": stage, "node_id": job.Placement[strconv.Itoa(stage)], "cause_stage": job.CauseStage})
				}
			}
		}
	}
	now := time.Now()
	recent := 0
	for _, at := range current.LaunchTimes {
		if now.Sub(time.UnixMilli(at)) < 900*time.Second {
			recent++
		}
	}
	if recent >= 4 {
		c.finish(current, store.Failed, "RESTART_BUDGET_EXHAUSTED")
		c.mu.Unlock()
		return
	}
	delay := c.cfg.RestartDelay
	for k := 0; k < job.Chain && delay < 60*time.Second; k++ {
		delay *= 2
	}
	if delay > 60*time.Second {
		delay = 60 * time.Second
	}
	when := now.Add(delay)
	if current.NotBefore != 0 {
		when = time.UnixMilli(current.NotBefore)
	} else {
		_, err = c.jobs.Update(job.ID, func(j *store.Job) error { j.NotBefore = when.UnixMilli(); return nil })
		if err != nil {
			c.mu.Unlock()
			return
		}
		c.events.Append(job.ID, job.AttemptID, "restart_scheduled", map[string]any{"next_attempt": job.Attempt + 1, "not_before_unix_ms": when.UnixMilli()})
	}
	c.mu.Unlock()
	time.Sleep(time.Until(when))
	c.mu.Lock()
	defer c.mu.Unlock()
	current, err = c.jobs.Get(job.ID)
	if err == nil && current.State == store.Running && current.AttemptID == job.AttemptID && current.Incident != "" {
		c.begin(current, true)
	}
}
func (c *Controller) Cancel(jobID string) (store.Job, error) {
	c.mu.Lock()
	job, err := c.jobs.Get(jobID)
	if err != nil {
		c.mu.Unlock()
		return job, err
	}
	if job.State == store.Cancelled {
		c.mu.Unlock()
		return job, nil
	}
	if job.State.Terminal() {
		c.mu.Unlock()
		return job, errInvalidState
	}
	if _, err = c.jobs.Update(jobID, func(j *store.Job) error { j.Incident = "cancelled"; return nil }); err != nil {
		c.mu.Unlock()
		return job, err
	}
	c.fencing[jobID] = true
	c.mu.Unlock()
	err = c.killAll(job)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil {
		return job, err
	}
	if len(job.Placement) > 0 {
		c.events.Append(jobID, job.AttemptID, "attempt_fenced", map[string]any{"reason": "cancelled"})
	}
	c.finish(job, store.Cancelled, "")
	delete(c.fencing, jobID)
	return c.jobs.Get(jobID)
}
