// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package controller schedules jobs, starts their stages through the node
// agents and recovers them from failures.
//
// Every decision is made in a round of schedule from the stored state of the
// job. A round never waits: it makes the next transition, or asks the agents
// for what that transition needs and leaves the rest to a later round. All
// requests to agents are idempotent, so a controller that was killed at any
// point repeats them and continues where the journal ends.
package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"sync"
	"time"

	"heron/internal/agentapi"
	"heron/internal/store"
	"heron/internal/topology"
)

const (
	stages = store.Stages

	roundInterval = 250 * time.Millisecond
	agentTimeout  = 15 * time.Second // one try of one request
	launchTimeout = 60 * time.Second // a node that confirms no launch for this long is lost
	cancelWait    = 2 * time.Second  // a cancel request is answered after this time at the latest
)

var errInvalidState = errors.New("job is in a terminal state")

var terminalEvents = map[store.State]string{
	store.Succeeded: "job_succeeded",
	store.Failed:    "job_failed",
	store.Cancelled: "job_cancelled",
}

// Agents is the controller's side of the node agents. A nil error confirms the
// effect; after any other result the request may or may not have been executed.
type Agents interface {
	Launch(ctx context.Context, nodeID string, req agentapi.LaunchRequest) error
	Stop(ctx context.Context, nodeID string, req agentapi.StopRequest) error
	Reach(ctx context.Context, nodeID, peerID string) error
}

// Config configures a controller.
type Config struct {
	StateDir   string
	Topology   *topology.Topology
	MasterPort int
}

// Controller owns all jobs of the cluster.
type Controller struct {
	cfg     Config
	jobs    *store.Store
	agents  Agents
	metrics *Metrics
	wake    chan struct{}

	mu      sync.Mutex // serializes decisions, never held while an agent works
	ready   bool
	calls   map[string]*call     // requests to agents on behalf of the current attempt
	exits   map[string]time.Time // first report of each exit that is not explained yet
	settled map[string]bool      // finished jobs whose checkpoint directory is clean
}

// New opens the durable state. Call Recover before the API is announced as
// ready, then Run.
func New(cfg Config) (*Controller, error) {
	if cfg.MasterPort == 0 {
		cfg.MasterPort = 29500
	}
	jobs, err := store.Open(filepath.Join(cfg.StateDir, "jobs"))
	if err != nil {
		return nil, err
	}
	return &Controller{cfg: cfg, jobs: jobs, agents: NewLauncher(cfg.Topology), metrics: NewMetrics(),
		wake: make(chan struct{}, 1), calls: map[string]*call{}, exits: map[string]time.Time{},
		settled: map[string]bool{}}, nil
}

// Recover makes the first round, which brings the event history and the
// checkpoint directories up to date with what happened without a controller.
func (c *Controller) Recover() {
	c.schedule()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ready = true
}

// Ready reports whether Recover has finished.
func (c *Controller) Ready() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ready
}

// Run schedules until ctx ends.
func (c *Controller) Run(ctx context.Context) {
	ticker := time.NewTicker(roundInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-c.wake:
		}
		c.schedule()
	}
}

// poke asks for a round without waiting for the ticker.
func (c *Controller) poke() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// schedule makes one round: it advances the oldest unfinished job and cleans up
// after finished ones.
func (c *Controller) schedule() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, job := range c.jobs.List() {
		if !job.State.Terminal() {
			c.advance(job)
			return
		}
		if !c.settled[job.ID] {
			c.prune(job, c.catalog(job))
			c.settled[job.ID] = true
		}
	}
}

func (c *Controller) advance(job store.Job) {
	if job.State == store.Pending {
		c.begin(job)
		return
	}
	commits, ok := c.recordCheckpoints(job)
	if !ok {
		return
	}
	c.prune(job, commits)
	switch {
	case job.Fenced() && !job.CancelRequested:
		c.relaunch(job)
	case job.CancelRequested, job.Incident != nil && !job.Incident.Replace:
		c.endAttempt(job)
	case job.Incident != nil:
		c.replaceStage(job)
	case job.Done == [stages]bool{true, true, true, true}:
		c.complete(job)
	default:
		c.launchStages(job)
	}
}

// change stores a transition. When that fails nothing has happened, and the
// next round makes the same decision again.
func (c *Controller) change(id string, fn func(*store.Tx)) bool {
	if _, err := c.jobs.Change(id, fn); err != nil {
		log.Printf("storing %s: %v", id, err)
		return false
	}
	c.poke()
	return true
}

// begin starts the next attempt of a job. The attempt is on record before its
// first process exists; launchStages then starts whatever is missing of it.
func (c *Controller) begin(job store.Job) {
	details := map[string]any{"attempt": job.Attempt + 1, "automatic": job.Attempt > 0, "source_step": nil}
	if step, ok := c.latestCheckpoint(job); ok {
		details["source_step"] = step
	}
	if job.Incident != nil {
		details["reason"] = job.Incident.Type
	}
	nodes := map[string]string{}
	stored := c.change(job.ID, func(tx *store.Tx) {
		tx.State = store.Running
		tx.Attempt++
		tx.AttemptID = fmt.Sprintf("%s-a%d", tx.ID, tx.Attempt)
		for stage, node := range c.cfg.Topology.Workers() {
			if stage < stages {
				tx.Nodes[stage] = node.ID
				nodes[fmt.Sprint(stage)] = node.ID
			}
		}
		tx.Incarnation, tx.Done = [stages]int{}, [stages]bool{}
		tx.Incident, tx.NotBefore = nil, 0
		tx.Launches = append(tx.Launches, time.Now().UnixMilli())
		if tx.Attempt > 1 {
			tx.Chain++
		}
		details["nodes"] = nodes
		tx.Record(tx.AttemptID, "attempt_started", details)
	})
	if stored {
		c.calls, c.exits = map[string]*call{}, map[string]time.Time{}
	}
}

// launchStages makes sure that every stage of the attempt was started.
func (c *Controller) launchStages(job store.Job) {
	for stage, node := range job.Nodes {
		launch := c.launch(job, stage)
		if !launch.done && time.Since(launch.since) > launchTimeout {
			c.openIncident(job, agentapi.StageReport{Kind: agentapi.ReportExited, Stage: stage, NodeID: node,
				Reason: "node_lost"})
			return
		}
	}
}

// launch asks for the current incarnation of a stage.
func (c *Controller) launch(job store.Job, stage int) *call {
	req := c.launchRequest(job, stage)
	key := fmt.Sprintf("launch of %s stage %d incarnation %d", job.AttemptID, stage, req.Incarnation)
	return c.ask(key, func(ctx context.Context) error {
		return c.agents.Launch(ctx, job.Nodes[stage], req)
	})
}

func (c *Controller) launchRequest(job store.Job, stage int) agentapi.LaunchRequest {
	master, _ := c.cfg.Topology.Node(job.Nodes[0])
	raw, _ := json.Marshal(job.Spec.Normalized()) // plain fields, cannot fail
	incarnation := job.Incarnation[stage]
	return agentapi.LaunchRequest{JobID: job.ID, Attempt: job.Attempt, AttemptID: job.AttemptID, Stage: stage,
		Incarnation: incarnation, Nodes: job.Nodes[:], Spec: raw, MasterAddr: master.Address,
		MasterPort: c.masterPort(job.Attempt, incarnation), CkptRoot: c.cfg.Topology.CkptRoot}
}

// masterPort gives each of the at most two communication generations of an
// attempt a rendezvous port that no other generation of the job uses.
func (c *Controller) masterPort(attempt, generation int) int {
	return c.cfg.MasterPort + (2*(attempt-1)+generation)%20000
}

// complete ends a job whose stages have all exited after their last step.
func (c *Controller) complete(job store.Job) {
	state, reason := store.Succeeded, ""
	if step, ok := c.latestCheckpoint(job); !ok || step != job.Spec.MaxSteps-1 {
		state, reason = store.Failed, "INTERNAL"
	}
	c.change(job.ID, func(tx *store.Tx) { finish(tx, state, reason) })
}

// finish makes the job terminal. No round advances a terminal job, so its
// terminal event is the last one and the only one.
func finish(tx *store.Tx, state store.State, reason string) {
	details := map[string]any{}
	if reason != "" {
		details["reason"] = reason
	}
	tx.State, tx.FailureReason, tx.Incident = state, reason, nil
	tx.Record(tx.AttemptID, terminalEvents[state], details)
}

// Cancel ends a job. The request is stored before any process is stopped, so
// neither a recovery in progress nor a new controller carries the job on. When
// the agents need longer than cancelWait the returned job is still RUNNING.
func (c *Controller) Cancel(id string) (store.Job, error) {
	c.mu.Lock()
	job, err := c.jobs.Get(id)
	if err == nil && !job.State.Terminal() && !job.CancelRequested {
		job, err = c.jobs.Change(id, func(tx *store.Tx) {
			tx.CancelRequested = true
			if tx.State == store.Pending {
				finish(tx, store.Cancelled, "")
			}
		})
	}
	c.mu.Unlock()
	c.poke()
	for deadline := time.Now().Add(cancelWait); err == nil && !job.State.Terminal() && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
		job, err = c.jobs.Get(id)
	}
	if err == nil && job.State.Terminal() && job.State != store.Cancelled {
		err = errInvalidState
	}
	return job, err
}

// call is a request to an agent. since is the time of the first try.
type call struct {
	since   time.Time
	retryAt time.Time
	running bool
	done    bool
}

// ask makes sure that send succeeds once and returns the state of that effort.
// The request runs in the background and is repeated after a failure for as long
// as later rounds ask for it.
func (c *Controller) ask(key string, send func(context.Context) error) *call {
	now := time.Now()
	request := c.calls[key]
	if request == nil {
		request = &call{since: now}
		c.calls[key] = request
	}
	if request.done || request.running || now.Before(request.retryAt) {
		return request
	}
	request.running = true
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), agentTimeout)
		defer cancel()
		err := send(ctx)
		if err != nil {
			log.Printf("%s: %v", key, err)
		}
		c.mu.Lock()
		request.running, request.done = false, err == nil
		request.retryAt = time.Now().Add(roundInterval)
		c.mu.Unlock()
		c.poke()
	}()
	return request
}
