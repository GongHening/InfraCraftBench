// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"heron/internal/store"
)

// mark writes the barrier markers of the stages of an attempt.
func mark(t *testing.T, c *Controller, job store.Job, phase string, step int, members ...int) {
	t.Helper()
	if err := os.MkdirAll(c.localDir(job), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, stage := range members {
		path := filepath.Join(c.localDir(job), fmt.Sprintf("%s-%d", phase, stage))
		if err := os.WriteFile(path, []byte(strconv.Itoa(step)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestLocalCut(t *testing.T) {
	agents := &fakeAgents{}
	c := newController(t, newConfig(t), agents)
	job := running(t, c, agents, "local_stage")
	death := exit(job, 0, 9, -1)
	expect := func(what string, step int, replace bool) {
		t.Helper()
		if gotStep, got := c.localCut(job, death); gotStep != step || got != replace {
			t.Fatalf("%s: step %d, replace %v", what, gotStep, got)
		}
	}
	expect("no marker at all", 0, false)
	mark(t, c, job, "drained", 0, 0, 1, 2, 3)
	expect("the first step has no completed predecessor", 0, false)
	mark(t, c, job, "drained", 7, 0, 1, 2)
	mark(t, c, job, "drained", 6, 3)
	mark(t, c, job, "updated", 6, 0, 1, 2, 3)
	mark(t, c, job, "accepted", 6, 0, 1, 2, 3)
	expect("stage 3 is still in step 6", 0, false)
	mark(t, c, job, "drained", 7, 3)
	expect("split update of step 7", 7, true)
	mark(t, c, job, "updated", 7, 1, 2, 3)
	expect("survivors that finish before the report arrives", 7, true)
	mark(t, c, job, "updated", 7, 0)
	expect("a completed update", 0, false)
	mark(t, c, job, "updated", 6, 0)
	job.Incarnation[2] = 1
	expect("a second replacement in the attempt", 0, false)
	job.Incarnation[2] = 0
	death.Signal, death.ExitCode = 0, 1
	expect("an exit without a kill", 0, false)
}

func TestReplacementWithinTheAttempt(t *testing.T) {
	agents := &fakeAgents{}
	c := newController(t, newConfig(t), agents)
	job := running(t, c, agents, "local_stage")
	mark(t, c, job, "drained", 5, 0, 1, 2, 3)
	death := exit(job, 1, 9, -1)
	if !c.HandleReport(death) {
		t.Fatal("exit report refused")
	}
	job = until(t, c, "replacement", func(job store.Job) bool { return job.Replaced() && job.Incident == nil })
	if !c.HandleReport(death) {
		t.Fatal("the repeated report of the replaced process was refused")
	}
	launches := agents.executed()
	last := launches[len(launches)-1]
	if len(launches) != stages+1 || last.Attempt != 1 || last.Stage != 1 || last.Incarnation != 1 {
		t.Fatalf("launches %+v", launches)
	}
	var command map[string]int
	if !readJSON(filepath.Join(c.localDir(job), "rejoin.json"), &command) {
		t.Fatal("survivors were not called to the new group")
	}
	if command["stage"] != 1 || command["next_step"] != 5 || command["port"] == launches[0].MasterPort {
		t.Fatalf("command %+v", command)
	}

	// The next failure ends the attempt, whichever process it hits.
	if !c.HandleReport(exit(job, 1, 9, -1)) {
		t.Fatal("exit report of the replacement refused")
	}
	until(t, c, "second attempt", func(store.Job) bool { return len(agents.executed()) == 2*stages+1 })
	want := []string{"job_submitted", "attempt_started", "worker_failed", "stage_replaced", "worker_failed",
		"attempt_fenced", "peer_aborted", "peer_aborted", "peer_aborted", "restart_scheduled", "attempt_started"}
	if got := history(c, job.ID); !slices.Equal(got, want) {
		t.Fatalf("events %v", got)
	}
}

// A survivor can die before the replacement was started.
func TestSecondFailureOverrulesTheReplacement(t *testing.T) {
	agents := &fakeAgents{}
	c := newController(t, newConfig(t), agents)
	job := running(t, c, agents, "local_stage")
	mark(t, c, job, "drained", 5, 0, 1, 2, 3)
	agents.lose("launch")
	c.HandleReport(exit(job, 1, 9, -1))
	job = until(t, c, "incident", func(job store.Job) bool { return job.Incident != nil })
	if !job.Incident.Replace {
		t.Fatalf("incident %+v", job.Incident)
	}
	if !c.HandleReport(exit(job, 3, 9, -1)) {
		t.Fatal("second exit report refused")
	}
	agents.lose("")
	until(t, c, "second attempt", func(store.Job) bool { return len(agents.executed()) >= 2*stages })
	causes := []int{}
	for _, event := range c.jobs.Events(job.ID) {
		switch event.Type {
		case "stage_replaced":
			t.Fatal("a replacement was reported for an attempt that had ended")
		case "peer_aborted":
			causes = append(causes, event.Int("cause_stage"))
		}
	}
	if !slices.Equal(causes, []int{3, 3, 3}) {
		t.Fatalf("peers were lost to stages %v", causes)
	}
}
