// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package launch starts, supervises and restarts rank cohorts through node agents.
package launch

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"osprey/controller/internal/ckpt"
	"osprey/controller/internal/inventory"
	"osprey/controller/internal/jobs"
	"osprey/controller/internal/metrics"
	"osprey/controller/internal/wire"
)

// MaxRestarts bounds automatic cohort restarts per job.
const MaxRestarts = 3

// Launcher owns the attempt lifecycle of every job.
type Launcher struct {
	store   *jobs.Store
	catalog *ckpt.Catalog
	inv     *inventory.Inventory
	metrics *metrics.Registry
	client  *http.Client

	mu      sync.Mutex
	exits   map[string]map[int]wire.ExitReport
	failing map[string]bool
	misses  map[string]int
}

// New creates a launcher.
func New(store *jobs.Store, catalog *ckpt.Catalog, inv *inventory.Inventory, registry *metrics.Registry) *Launcher {
	return &Launcher{store: store, catalog: catalog, inv: inv, metrics: registry,
		client:  &http.Client{Timeout: 10 * time.Second},
		exits:   map[string]map[int]wire.ExitReport{},
		failing: map[string]bool{},
		misses:  map[string]int{}}
}

func (l *Launcher) post(url string, body interface{}) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	resp, err := l.client.Post(url, "application/json", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("%s: HTTP %d", url, resp.StatusCode)
	}
	return nil
}

func (l *Launcher) pickNodes(world int) ([]inventory.Node, error) {
	if world < 1 || world > len(l.inv.Workers) {
		return nil, fmt.Errorf("need %d workers, inventory has %d", world, len(l.inv.Workers))
	}
	return append([]inventory.Node(nil), l.inv.Workers[:world]...), nil
}

func attemptJob(job jobs.Job, attemptID string, world int) map[string]interface{} {
	spec := job.Spec
	return map[string]interface{}{
		"job_id":     job.ID,
		"attempt_id": attemptID,
		"name":       spec.Name,
		"seed":       spec.Seed,
		"max_steps":  spec.MaxSteps,
		"world_size": world,
		"model": map[string]interface{}{
			"memory_log2_rows":    spec.Model.MemoryLog2Rows,
			"memory_warmup_steps": spec.Model.MemoryWarmupSteps,
		},
		"checkpoint": map[string]interface{}{
			"interval_steps": spec.Checkpoint.IntervalSteps,
			"keep_last":      spec.Checkpoint.KeepLast,
		},
	}
}

// Start launches the first attempt of a queued job.
func (l *Launcher) Start(jobID string) error {
	job, ok := l.store.Get(jobID)
	if !ok {
		return jobs.ErrNotFound
	}
	return l.launch(job, job.Spec.WorldSize, l.catalog.LatestStep(jobID))
}

func (l *Launcher) launch(job jobs.Job, world int, resume *int) error {
	nodes, err := l.pickNodes(world)
	if err != nil {
		return err
	}
	attemptID := fmt.Sprintf("a%d-%s", len(job.Attempts)+1, jobs.NewID("", 3))
	names := make([]string, len(nodes))
	for i, node := range nodes {
		names[i] = node.ID
	}
	attempt := jobs.Attempt{ID: attemptID, WorldSize: world, ResumeStep: resume, Nodes: names, StartedMs: jobs.NowMs()}
	if _, err := l.store.Update(job.ID, func(j *jobs.Job) {
		j.State = jobs.Running
		j.Attempts = append(j.Attempts, attempt)
	}); err != nil {
		return err
	}
	l.mu.Lock()
	l.exits[attemptID] = map[int]wire.ExitReport{}
	l.mu.Unlock()
	spec := attemptJob(job, attemptID, world)
	for rank, node := range nodes {
		request := wire.LaunchRequest{JobID: job.ID, AttemptID: attemptID, Rank: rank, WorldSize: world,
			MasterAddr: nodes[0].Address, MasterPort: l.inv.RendezvousPort, ResumeStep: resume, Job: spec}
		if err := l.post(node.AgentURL()+"/v1/launch", request); err != nil {
			l.store.AddEvent(job.ID, "launch_error", attemptID, map[string]interface{}{"node": node.ID, "error": err.Error()})
			return err
		}
	}
	var resumeValue interface{}
	if resume != nil {
		resumeValue = *resume
	}
	l.store.AddEvent(job.ID, "attempt_started", attemptID,
		map[string]interface{}{"world_size": world, "resume_step": resumeValue, "nodes": names})
	return nil
}

// HandleExit processes a rank exit reported by an agent.
func (l *Launcher) HandleExit(report wire.ExitReport) {
	job, ok := l.store.Get(report.JobID)
	if !ok || job.State.Terminal() {
		return
	}
	current := job.Current()
	if current == nil || current.ID != report.AttemptID {
		return // late report from a replaced attempt
	}
	l.mu.Lock()
	ranks, known := l.exits[report.AttemptID]
	if !known {
		ranks = map[int]wire.ExitReport{}
		l.exits[report.AttemptID] = ranks
	}
	ranks[report.Rank] = report
	finished := len(ranks)
	clean := true
	for _, seen := range ranks {
		if seen.ExitCode != 0 || seen.Signal != "" {
			clean = false
		}
	}
	l.mu.Unlock()
	if !clean && !job.CancelRequested {
		l.fail(job, *current, report)
		return
	}
	if finished < current.WorldSize {
		return
	}
	state, kind := jobs.Completed, "completed"
	if job.CancelRequested {
		state, kind = jobs.Cancelled, "cancelled"
	}
	l.store.Update(job.ID, func(j *jobs.Job) {
		j.State = state
		if a := j.Current(); a != nil {
			a.EndedMs = jobs.NowMs()
			a.Outcome = kind
		}
	})
	l.store.AddEvent(job.ID, kind, current.ID, nil)
}

func (l *Launcher) fail(job jobs.Job, attempt jobs.Attempt, report wire.ExitReport) {
	l.mu.Lock()
	if l.failing[attempt.ID] {
		l.mu.Unlock()
		return
	}
	l.failing[attempt.ID] = true
	l.mu.Unlock()
	l.store.AddEvent(job.ID, "attempt_failed", attempt.ID, map[string]interface{}{
		"rank": report.Rank, "node": report.Node, "exit_code": report.ExitCode, "signal": report.Signal})
	// Survivors usually exit on their own once Gloo notices the dead peer.
	go l.killAttempt(job.ID, attempt)
	if job.Restarts >= MaxRestarts {
		l.store.Update(job.ID, func(j *jobs.Job) {
			j.State = jobs.Failed
			j.Reason = "restart budget exhausted"
		})
		l.store.AddEvent(job.ID, "failed", attempt.ID, map[string]interface{}{"reason": "restart budget exhausted"})
		return
	}
	updated, err := l.store.Update(job.ID, func(j *jobs.Job) {
		j.Restarts++
		if a := j.Current(); a != nil {
			a.EndedMs = jobs.NowMs()
			a.Outcome = "failed"
		}
	})
	if err != nil {
		return
	}
	l.metrics.IncRestarts(job.ID)
	if err := l.launch(updated, attempt.WorldSize, l.catalog.LatestStep(job.ID)); err != nil {
		log.Printf("relaunch %s failed: %v", job.ID, err)
		l.store.Update(job.ID, func(j *jobs.Job) {
			j.State = jobs.Failed
			j.Reason = "relaunch failed: " + err.Error()
		})
	}
}

func (l *Launcher) killAttempt(jobID string, attempt jobs.Attempt) {
	for _, nodeID := range attempt.Nodes {
		node, ok := l.inv.Worker(nodeID)
		if !ok {
			continue
		}
		if err := l.post(node.AgentURL()+"/v1/kill", wire.KillRequest{JobID: jobID, AttemptID: attempt.ID}); err != nil {
			log.Printf("kill %s on %s: %v", attempt.ID, nodeID, err)
		}
	}
}

// Cancel asks the ranks to stop and kills them after a grace period.
func (l *Launcher) Cancel(jobID string) (jobs.Job, error) {
	job, err := l.store.Update(jobID, func(j *jobs.Job) { j.CancelRequested = true })
	if err != nil || job.State.Terminal() {
		return job, err
	}
	current := job.Current()
	if current == nil {
		return l.store.Update(jobID, func(j *jobs.Job) { j.State = jobs.Cancelled })
	}
	for _, nodeID := range current.Nodes {
		if node, ok := l.inv.Worker(nodeID); ok {
			if err := l.post(node.AgentURL()+"/v1/stop", wire.StopRequest{JobID: jobID}); err != nil {
				log.Printf("stop %s on %s: %v", jobID, nodeID, err)
			}
		}
	}
	attempt := *current
	time.AfterFunc(30*time.Second, func() { l.killAttempt(jobID, attempt) })
	l.store.AddEvent(jobID, "cancel_requested", attempt.ID, nil)
	return job, nil
}

// Monitor polls agents of running attempts and treats unreachable nodes as failures.
func (l *Launcher) Monitor(stop <-chan struct{}) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			l.poll()
		}
	}
}

func (l *Launcher) poll() {
	for _, job := range l.store.List() {
		if job.State != jobs.Running {
			continue
		}
		current := job.Current()
		if current == nil {
			continue
		}
		for rank, nodeID := range current.Nodes {
			node, ok := l.inv.Worker(nodeID)
			if !ok {
				continue
			}
			healthy := false
			if resp, err := l.client.Get(node.AgentURL() + "/healthz"); err == nil {
				healthy = resp.StatusCode == http.StatusOK
				resp.Body.Close()
			}
			l.mu.Lock()
			if healthy {
				l.misses[nodeID] = 0
			} else {
				l.misses[nodeID]++
			}
			missed := l.misses[nodeID]
			l.mu.Unlock()
			if missed >= 3 {
				l.HandleExit(wire.ExitReport{JobID: job.ID, AttemptID: current.ID, Rank: rank, Node: nodeID,
					ExitCode: -1, Signal: "agent_unreachable"})
			}
		}
	}
}
