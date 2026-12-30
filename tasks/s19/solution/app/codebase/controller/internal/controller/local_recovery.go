// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"heron/internal/agentapi"
	"heron/internal/store"
)

// localDir holds the barrier markers of trainer/heron/local_recovery.py.
func (c *Controller) localDir(job store.Job) string {
	return filepath.Join(c.jobDir(job), "meta", "local-"+job.AttemptID)
}

// localCut decides whether a dead stage can be replaced within the attempt, and
// which step has to be redone. Each stage publishes "drained" after its last
// transfer of a step, "updated" after its own update and "accepted" after
// seeing all four updates. The dead stage can only be replaced when all four
// had drained the same step and it had not reported its own update: otherwise a
// survivor may have moved on, and the step can no longer be taken back.
func (c *Controller) localCut(job store.Job, r agentapi.StageReport) (int, bool) {
	if job.Spec.RecoveryMode != "local_stage" || job.Incident != nil || job.Replaced() ||
		r.Signal != int(syscall.SIGKILL) {
		return 0, false
	}
	step := 0
	for stage := 0; stage < stages; stage++ {
		drained, err := c.marker(job, "drained", stage)
		if err != nil || drained < 1 || drained >= job.Spec.MaxSteps || (stage > 0 && drained != step) {
			return 0, false
		}
		step = drained
	}
	// Only the markers of the dead stage are final. The survivors can finish
	// their updates at any time before they learn about the failure.
	for _, phase := range []string{"updated", "accepted"} {
		reached, err := c.marker(job, phase, r.Stage)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil || reached >= step {
			return 0, false
		}
	}
	return step, true
}

func (c *Controller) marker(job store.Job, phase string, stage int) (int, error) {
	data, err := os.ReadFile(filepath.Join(c.localDir(job), fmt.Sprintf("%s-%d", phase, stage)))
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(string(data))
}

// replaceStage starts the second incarnation of the dead stage and then calls
// the survivors to a new group. Both steps can be repeated without effect, so a
// new controller simply does them again.
func (c *Controller) replaceStage(job store.Job) {
	stage, step := job.Incident.Stage, job.Incident.Step
	launch := c.launch(job, stage)
	if !launch.done {
		if time.Since(launch.since) > launchTimeout {
			c.change(job.ID, func(tx *store.Tx) { tx.Incident.Replace = false })
		}
		return
	}
	if err := c.callRejoin(job, stage, step); err != nil {
		log.Printf("replacing stage %d of %s: %v", stage, job.AttemptID, err)
		return
	}
	c.change(job.ID, func(tx *store.Tx) {
		tx.Incident = nil
		tx.Record(tx.AttemptID, "stage_replaced", map[string]any{
			"stage": stage, "source_step": step - 1, "next_step": step})
	})
}

// callRejoin publishes the command that ends the barrier of the survivors and
// for which the replacement waits.
func (c *Controller) callRejoin(job store.Job, stage, step int) error {
	command, err := json.Marshal(map[string]int{"stage": stage, "next_step": step,
		"port": c.masterPort(job.Attempt, job.Incarnation[stage])})
	if err != nil {
		return err
	}
	path := filepath.Join(c.localDir(job), "rejoin.json")
	if err := os.WriteFile(path+".tmp", command, 0o644); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}
