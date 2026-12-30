// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"context"
	"fmt"
	"syscall"
	"time"

	"heron/internal/agentapi"
	"heron/internal/store"
)

// Incident types, which are also the types of the events that report them.
const (
	workerFailed = "worker_failed"
	hangDetected = "hang_detected"
)

const (
	launchBudget = 4 // automatic launches in budgetWindow
	budgetWindow = 900 * time.Second
	minSpacing   = 5 * time.Second
	maxSpacing   = 60 * time.Second
	// The first process of an attempt appears a little after its launch is on
	// record. The margin keeps the spacing of the processes above the minimum.
	spacingMargin = 250 * time.Millisecond

	steadySteps = 20                // consecutive steps that end an incident chain
	linkWait    = 120 * time.Second // longest wait for a stalled link before trying it anyway
)

// HandleReport takes over the observation of an agent. False asks the agent to
// send it again: it has had no effect yet.
func (c *Controller) HandleReport(r agentapi.StageReport) bool {
	switch r.Kind {
	case agentapi.ReportSample:
		c.metrics.Observe(r)
	case agentapi.ReportMetrics:
		c.metrics.Observe(r)
		c.poke() // the step may have published a checkpoint
	case agentapi.ReportHung:
		return c.handleHang(r)
	case agentapi.ReportExited:
		return c.handleExit(r)
	}
	return true
}

// concerns reports whether r is about a process of the attempt that is running.
// Exits of a fenced attempt and of a replaced process change nothing any more.
func concerns(job store.Job, r agentapi.StageReport) bool {
	return job.State == store.Running && job.AttemptID == r.AttemptID && !job.Fenced() && !job.CancelRequested &&
		r.Stage >= 0 && r.Stage < stages && r.Incarnation == job.Incarnation[r.Stage]
}

func (c *Controller) handleHang(r agentapi.StageReport) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	job, err := c.jobs.Get(r.JobID)
	if err != nil || !concerns(job, r) || job.Incident != nil {
		return true
	}
	return c.openIncident(job, r)
}

func (c *Controller) handleExit(r agentapi.StageReport) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	job, err := c.jobs.Get(r.JobID)
	if err != nil || !concerns(job, r) {
		return true
	}
	if r.ExitCode == 0 && r.Signal == 0 {
		return c.change(job.ID, func(tx *store.Tx) { tx.Done[r.Stage] = true })
	}
	if job.Incident != nil && !job.Incident.Replace {
		return true // the attempt is being ended, which this process did not survive
	}
	key := fmt.Sprintf("%s/%d/%d", r.AttemptID, r.Stage, r.Incarnation)
	first, seen := c.exits[key]
	if !seen {
		first = time.Now()
		c.exits[key] = first
	}
	if time.Since(first) < patience(r) {
		return false
	}
	return c.openIncident(job, r)
}

// patience is how long an exit waits for a better explanation than itself. The
// death of one stage makes the others fail too, and their reports can arrive
// first. The agent repeats the report meanwhile.
func patience(r agentapi.StageReport) time.Duration {
	switch {
	case r.Signal != 0 && r.Signal != int(syscall.SIGABRT):
		return 0 // the loss of a peer sends no signal, but a library may abort over it
	case r.ExitCode == agentapi.ExitPeerLost:
		return 3 * time.Second
	default:
		return time.Second
	}
}

// openIncident stores a failure of the attempt together with its event. It is
// called without an open incident or to overrule a stage replacement.
func (c *Controller) openIncident(job store.Job, r agentapi.StageReport) bool {
	incident := store.Incident{Type: workerFailed, Stage: r.Stage, Link: r.Link}
	details := map[string]any{"wait_for": c.metrics.waitFor(job, r)}
	if r.Kind == agentapi.ReportHung {
		incident.Type = hangDetected
		affected := r.Link
		if affected == nil {
			affected = []int{r.Stage}
		}
		details["reason"], details["stages"], details["link"] = r.Reason, affected, r.Link
	} else {
		incident.Step, incident.Replace = c.localCut(job, r)
		reason := r.Reason
		if reason == "" {
			reason = "process_exit"
		}
		details["stage"], details["node_id"], details["reason"] = r.Stage, r.NodeID, reason
		details["signal"], details["exit_code"] = r.Signal, r.ExitCode
	}
	return c.change(job.ID, func(tx *store.Tx) {
		tx.Incident = &incident
		if incident.Replace {
			tx.Incarnation[r.Stage]++
		}
		tx.Record(tx.AttemptID, incident.Type, details)
	})
}

// stopStages fences the attempt on every node. True means that its processes
// are gone and that no launch still on its way will start another one.
func (c *Controller) stopStages(job store.Job) bool {
	stopped := true
	for _, node := range job.Nodes {
		request := c.ask(fmt.Sprintf("stop of %s on %s", job.AttemptID, node), func(ctx context.Context) error {
			return c.agents.Stop(ctx, node, agentapi.StopRequest{JobID: job.ID, Attempt: job.Attempt})
		})
		stopped = stopped && request.done
	}
	return stopped
}

// endAttempt fences the attempt and stores what follows from it: the end of the
// job, or the time of the next attempt.
func (c *Controller) endAttempt(job store.Job) {
	if !job.Fenced() {
		if !c.stopStages(job) {
			return
		}
		// The writers are gone, so this look finds everything they published.
		if _, ok := c.recordCheckpoints(job); !ok {
			return
		}
	}
	if c.metrics.steps(job) >= steadySteps {
		job.Chain = 0
	}
	when, allowed := nextLaunch(job, time.Now())
	c.change(job.ID, func(tx *store.Tx) {
		if !tx.Fenced() {
			recordFence(tx)
		}
		switch {
		case tx.CancelRequested:
			finish(tx, store.Cancelled, "")
		case !allowed:
			finish(tx, store.Failed, "RESTART_BUDGET_EXHAUSTED")
		default:
			tx.Chain, tx.NotBefore = job.Chain, when.UnixMilli()
			tx.Record(tx.AttemptID, "restart_scheduled", map[string]any{
				"next_attempt": tx.Attempt + 1, "not_before_unix_ms": tx.NotBefore})
		}
	})
}

// recordFence reports the end of the attempt and, when a dead stage caused it,
// what became of the other stages.
func recordFence(tx *store.Tx) {
	reason := "cancelled"
	if tx.Incident != nil {
		reason = tx.Incident.Type
	}
	tx.Record(tx.AttemptID, "attempt_fenced", map[string]any{"reason": reason})
	if reason != workerFailed {
		return
	}
	for stage, node := range tx.Nodes {
		if stage != tx.Incident.Stage {
			tx.Record(tx.AttemptID, "peer_aborted", map[string]any{
				"stage": stage, "node_id": node, "cause_stage": tx.Incident.Stage})
		}
	}
}

// nextLaunch returns the earliest time of the next automatic launch, and false
// when that launch would exceed the restart budget.
func nextLaunch(job store.Job, now time.Time) (time.Time, bool) {
	spacing := minSpacing
	for k := 0; k < job.Chain && spacing < maxSpacing; k++ {
		spacing *= 2
	}
	last := job.Launches[len(job.Launches)-1]
	when := time.UnixMilli(last).Add(min(spacing, maxSpacing) + spacingMargin)
	if when.Before(now) {
		when = now
	}
	recent := 0
	for _, at := range job.Launches[1:] { // the first launch was not automatic
		if when.Sub(time.UnixMilli(at)) < budgetWindow {
			recent++
		}
	}
	return when, recent < launchBudget
}

// relaunch begins the next attempt when it is due. After a link stall it first
// waits until the link carries packets again: an attempt over a dead link would
// stall like the last one and only use up the budget.
func (c *Controller) relaunch(job store.Job) {
	if time.Now().UnixMilli() < job.NotBefore {
		return
	}
	if link := job.Incident.Link; link != nil {
		from, to := job.Nodes[link[0]], job.Nodes[link[1]]
		probe := c.ask(fmt.Sprintf("probe of the link from %s to %s", from, to), func(ctx context.Context) error {
			return c.agents.Reach(ctx, from, to)
		})
		if !probe.done && time.Since(probe.since) < linkWait {
			return
		}
	}
	c.begin(job)
}
