// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"heron/internal/agentapi"
	"heron/internal/store"
)

const localIncident = "replace_stage"

func (c *Controller) localDir(job store.Job) string {
	return filepath.Join(c.cfg.Topology.CkptRoot, job.ID, "meta", "local-"+job.AttemptID)
}

// The four high-water marks are published after all sends and the clipping
// collective complete. A victim killed inside step_end cannot publish its
// updated marker, so every peer stays behind a non-Gloo barrier.
func (c *Controller) localCut(job store.Job, r agentapi.StageReport) (int, bool) {
	if job.Spec.RecoveryMode != "local_stage" || job.ReplacedPID != 0 ||
		r.Kind != agentapi.ReportExited || r.Signal != 9 || r.PID <= 0 ||
		r.Stage < 0 || r.Stage >= stages || job.Placement[strconv.Itoa(r.Stage)] != r.NodeID {
		return 0, false
	}
	dir := c.localDir(job)
	step := -1
	for rank := 0; rank < stages; rank++ {
		buf, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("drained-%d", rank)))
		if err != nil {
			return 0, false
		}
		n, err := strconv.Atoi(string(buf))
		if err != nil || n < 1 || n >= job.Spec.MaxSteps || (rank != 0 && n != step) {
			return 0, false
		}
		step = n
	}
	// Only the victim's markers are stable after exit. Survivors can finish
	// their updates before this report arrives. If the victim also returned
	// from step_end, fence the attempt even if accepted still trails updated.
	for _, phase := range []string{"updated", "accepted"} {
		buf, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("%s-%d", phase, r.Stage)))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		n, parseErr := strconv.Atoi(string(buf))
		if err != nil || parseErr != nil || n < 0 || n >= step {
			return 0, false
		}
	}
	return step, true
}

// Retry with the same identity after a lost reply or controller restart.
// The replacement waits for the command and for all old groups to retire
// before opening the fresh rendezvous, even when it is rank zero.
func (c *Controller) replaceStage(job store.Job) error {
	raw, err := json.Marshal(job.Spec.Normalized())
	if err != nil {
		return err
	}
	req := c.launchRequest(job, job.CauseStage, job.ReplacedPID, raw)
	node := job.Placement[strconv.Itoa(job.CauseStage)]
	if _, err := c.launcher.Launch(context.Background(), node, req); err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	current, err := c.jobs.Get(job.ID)
	if err != nil || current.State != store.Running || current.AttemptID != job.AttemptID || current.Incident != localIncident {
		return err
	}
	recorded := false
	rows, _ := c.events.Page(job.ID, 0, 1<<30)
	for _, row := range rows {
		if row.Type == "stage_replaced" && row.AttemptID != nil && *row.AttemptID == job.AttemptID {
			recorded = true
			break
		}
	}
	if !recorded {
		c.events.Append(job.ID, job.AttemptID, "stage_replaced", map[string]any{
			"stage": job.CauseStage, "source_step": job.ReplayStep - 1, "next_step": job.ReplayStep,
		})
	}
	command, err := json.Marshal(map[string]int{
		"stage": job.CauseStage, "next_step": job.ReplayStep, "port": req.MasterPort,
	})
	if err != nil {
		return err
	}
	path := filepath.Join(c.localDir(job), "rejoin.json")
	if err := os.WriteFile(path+".tmp", command, 0644); err != nil {
		return err
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return err
	}
	_, err = c.jobs.Update(job.ID, func(j *store.Job) error {
		j.Incident = ""
		return nil
	})
	return err
}
