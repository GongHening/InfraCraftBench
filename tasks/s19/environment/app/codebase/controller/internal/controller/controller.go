// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package controller implements the Heron job controller: admission, placement,
// stage launch through node agents, and supervision of running stages.
package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"heron/internal/agentapi"
	"heron/internal/events"
	"heron/internal/store"
	"heron/internal/topology"
)

const stages = 4

var errInvalidState = errors.New("job is in a terminal state")

// Config configures a controller.
type Config struct {
	StateDir     string
	Topology     *topology.Topology
	MasterPort   int
	RestartDelay time.Duration
	AgentTimeout time.Duration
}

// Controller owns job state, scheduling and supervision.
type Controller struct {
	cfg      Config
	jobs     *store.Store
	events   *events.Log
	launcher *Launcher
	metrics  *Metrics
	wake     chan struct{}
	base     context.Context

	mu    sync.Mutex // serializes scheduling decisions
	ready bool
}

// New opens durable state and prepares a controller.
func New(cfg Config) (*Controller, error) {
	if cfg.MasterPort == 0 {
		cfg.MasterPort = 29500
	}
	if cfg.RestartDelay == 0 {
		cfg.RestartDelay = 2 * time.Second
	}
	if cfg.AgentTimeout == 0 {
		cfg.AgentTimeout = 3 * time.Second
	}
	jobs, err := store.Open(filepath.Join(cfg.StateDir, "jobs.json"))
	if err != nil {
		return nil, err
	}
	return &Controller{
		cfg:      cfg,
		jobs:     jobs,
		events:   events.NewLog(),
		launcher: NewLauncher(cfg.Topology, cfg.AgentTimeout),
		metrics:  NewMetrics(),
		wake:     make(chan struct{}, 1),
		base:     context.Background(),
	}, nil
}

func (c *Controller) poke() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// Recover resumes jobs that were running when the controller stopped.
func (c *Controller) Recover() {
	for _, job := range c.jobs.List() {
		if job.State != store.Running {
			continue
		}
		log.Printf("job %s was running before the controller restarted; relaunching %s", job.ID, job.AttemptID)
		c.launchAll(job)
	}
	c.mu.Lock()
	c.ready = true
	c.mu.Unlock()
}

// Ready reports whether startup recovery has finished.
func (c *Controller) Ready() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ready
}

// Run schedules pending jobs until ctx is cancelled.
func (c *Controller) Run(ctx context.Context) {
	c.base = ctx
	ticker := time.NewTicker(time.Second)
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
	var next *store.Job
	for _, job := range c.jobs.List() {
		if job.State == store.Running {
			return
		}
		if job.State == store.Pending && next == nil {
			candidate := job
			next = &candidate
		}
	}
	if next == nil {
		return
	}
	job, err := c.jobs.Update(next.ID, func(j *store.Job) error {
		j.State = store.Running
		j.Attempt++
		j.AttemptID = fmt.Sprintf("%s-a%d", j.ID, j.Attempt)
		j.Placement = c.placement()
		j.StagesDone = nil
		return nil
	})
	if err != nil {
		log.Printf("cannot start job %s: %v", next.ID, err)
		return
	}
	c.events.Append(job.ID, job.AttemptID, "attempt_started",
		map[string]any{"attempt": job.Attempt, "placement": job.Placement})
	go c.launchAll(job)
}

// placement puts stage s on the s-th worker in ID order.
func (c *Controller) placement() map[string]string {
	workers := c.cfg.Topology.Workers()
	out := make(map[string]string, stages)
	for s := 0; s < stages && s < len(workers); s++ {
		out[strconv.Itoa(s)] = workers[s].ID
	}
	return out
}

func (c *Controller) masterAddr(job store.Job) string {
	node, ok := c.cfg.Topology.Node(job.Placement["0"])
	if !ok {
		return "127.0.0.1"
	}
	return node.Address
}

func (c *Controller) launchStage(job store.Job, stage int) error {
	raw, err := json.Marshal(job.Spec)
	if err != nil {
		return err
	}
	req := agentapi.LaunchRequest{
		JobID: job.ID, AttemptID: job.AttemptID, Stage: stage, Stages: stages, Spec: raw,
		MasterAddr: c.masterAddr(job), MasterPort: c.cfg.MasterPort, CkptRoot: c.cfg.Topology.CkptRoot,
	}
	node := job.Placement[strconv.Itoa(stage)]
	resp, err := c.launcher.Launch(c.base, node, req)
	if err != nil {
		return err
	}
	c.events.Append(job.ID, job.AttemptID, "stage_started",
		map[string]any{"stage": stage, "node_id": node, "pid": resp.PID})
	return nil
}

func (c *Controller) launchAll(job store.Job) {
	for stage := 0; stage < stages; stage++ {
		if err := c.launchStage(job, stage); err != nil {
			log.Printf("job %s: launching stage %d failed: %v", job.ID, stage, err)
			c.fail(job.ID, "LAUNCH_FAILED")
			return
		}
	}
}

func (c *Controller) fail(jobID, reason string) {
	job, err := c.jobs.Update(jobID, func(j *store.Job) error {
		if j.State.Terminal() {
			return errInvalidState
		}
		j.State = store.Failed
		j.FailureReason = reason
		return nil
	})
	if err != nil {
		return
	}
	c.events.Append(job.ID, job.AttemptID, "job_failed", map[string]any{"reason": reason})
	c.killAll(job, 15)
	c.poke()
}

func (c *Controller) killAll(job store.Job, signal int) {
	for stage := 0; stage < stages; stage++ {
		node, ok := job.Placement[strconv.Itoa(stage)]
		if !ok {
			continue
		}
		if err := c.launcher.Kill(node, agentapi.KillRequest{JobID: job.ID, Stage: stage, Signal: signal}); err != nil {
			log.Printf("job %s: stopping stage %d on %s: %v", job.ID, stage, node, err)
		}
	}
}

// HandleReport applies one agent observation.
func (c *Controller) HandleReport(r agentapi.StageReport) {
	switch r.Kind {
	case agentapi.ReportMetrics:
		c.metrics.Observe(r)
	case agentapi.ReportExited:
		c.stageExited(r)
	case agentapi.ReportHung:
		c.stageHung(r)
	case agentapi.ReportStarted:
		log.Printf("job %s stage %d started on %s (pid %d)", r.JobID, r.Stage, r.NodeID, r.PID)
	default:
		log.Printf("unknown report kind %q from %s", r.Kind, r.NodeID)
	}
}

func (c *Controller) stageExited(r agentapi.StageReport) {
	job, err := c.jobs.Get(r.JobID)
	if err != nil || job.State != store.Running || r.AttemptID != job.AttemptID {
		return
	}
	if r.ExitCode == 0 && r.Signal == 0 {
		updated, err := c.jobs.Update(job.ID, func(j *store.Job) error {
			if !j.StageDone(r.Stage) {
				j.StagesDone = append(j.StagesDone, r.Stage)
			}
			if len(j.StagesDone) == stages {
				j.State = store.Succeeded
			}
			return nil
		})
		if err == nil && updated.State == store.Succeeded {
			c.events.Append(job.ID, job.AttemptID, "job_succeeded", nil)
			c.poke()
		}
		return
	}
	c.events.Append(job.ID, job.AttemptID, "stage_exited",
		map[string]any{"stage": r.Stage, "node_id": r.NodeID, "exit_code": r.ExitCode, "signal": r.Signal})
	c.metrics.Restart(job.ID)
	if _, err := c.jobs.Update(job.ID, func(j *store.Job) error {
		j.Restarts++
		return nil
	}); err != nil {
		return
	}
	go func() {
		time.Sleep(c.cfg.RestartDelay)
		current, err := c.jobs.Get(job.ID)
		if err != nil || current.State != store.Running {
			return
		}
		if err := c.launchStage(current, r.Stage); err != nil {
			log.Printf("job %s: restarting stage %d failed: %v", current.ID, r.Stage, err)
			return
		}
		c.events.Append(current.ID, current.AttemptID, "stage_restarted", map[string]any{"stage": r.Stage})
	}()
}

func (c *Controller) stageHung(r agentapi.StageReport) {
	job, err := c.jobs.Get(r.JobID)
	if err != nil || job.State != store.Running {
		return
	}
	c.events.Append(job.ID, job.AttemptID, "stage_hung",
		map[string]any{"stage": r.Stage, "node_id": r.NodeID, "stalled_for_ms": r.StalledForMs})
	node := job.Placement[strconv.Itoa(r.Stage)]
	if err := c.launcher.Kill(node, agentapi.KillRequest{JobID: job.ID, Stage: r.Stage, Signal: 9}); err != nil {
		log.Printf("job %s: cannot stop hung stage %d: %v", job.ID, r.Stage, err)
	}
}

// Cancel stops a pending or running job.
func (c *Controller) Cancel(jobID string) (store.Job, error) {
	job, err := c.jobs.Update(jobID, func(j *store.Job) error {
		if j.State.Terminal() {
			return errInvalidState
		}
		j.State = store.Cancelled
		return nil
	})
	if err != nil {
		return job, err
	}
	c.events.Append(job.ID, job.AttemptID, "job_cancelled", nil)
	if job.Placement != nil {
		go c.killAll(job, 15)
	}
	c.poke()
	return job, nil
}
