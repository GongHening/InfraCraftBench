// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"heron/internal/agentapi"
	"heron/internal/events"
	"heron/internal/spec"
	"heron/internal/store"
	"heron/internal/topology"
)

func TestLocalRecoveryWindow(t *testing.T) {
	c := Controller{cfg: Config{Topology: &topology.Topology{CkptRoot: t.TempDir()}, MasterPort: 29500}}
	job := store.Job{
		ID: "j-test", Attempt: 1, AttemptID: "a1", Placement: map[string]string{"0": "worker-0"},
		Spec: spec.JobSpec{RecoveryMode: "local_stage", MaxSteps: 10},
	}
	report := agentapi.StageReport{Kind: agentapi.ReportExited, PID: 70, Stage: 0, NodeID: "worker-0", Signal: 9}
	dir := c.localDir(job)
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	write := func(marker, step string) {
		if err := os.WriteFile(filepath.Join(dir, marker), []byte(step), 0644); err != nil {
			t.Fatal(err)
		}
	}
	for rank := 0; rank < stages; rank++ {
		write(fmt.Sprintf("drained-%d", rank), "0")
	}
	if _, ok := c.localCut(job, report); ok {
		t.Fatal("step zero has no completed predecessor")
	}
	for rank := 0; rank < stages; rank++ {
		write(fmt.Sprintf("drained-%d", rank), "7")
		write(fmt.Sprintf("updated-%d", rank), "6")
		write(fmt.Sprintf("accepted-%d", rank), "6")
	}
	write("drained-3", "6")
	if _, ok := c.localCut(job, report); ok {
		t.Fatal("disagreement on the interrupted step")
	}
	write("drained-3", "7")
	if step, ok := c.localCut(job, report); !ok || step != 7 {
		t.Fatalf("expected to roll back to step 6, got %d %v", step, ok)
	}
	first := c.launchRequest(job, 0, 0, nil)
	second := c.launchRequest(job, 0, report.PID, nil)
	if first.AttemptID != second.AttemptID || first.MasterPort == second.MasterPort {
		t.Fatal("replacement must keep the attempt and change the rendezvous")
	}
	for rank := 1; rank < stages; rank++ {
		write(fmt.Sprintf("updated-%d", rank), "7")
	}
	if step, ok := c.localCut(job, report); !ok || step != 7 {
		t.Fatal("survivors finishing before the exit report must not prevent local recovery")
	}
	write("updated-0", "7")
	if _, ok := c.localCut(job, report); ok {
		t.Fatal("all four updates finished before the kill, even though accepted still names step 6")
	}
	write("updated-0", "6")
	write("accepted-0", "7")
	if _, ok := c.localCut(job, report); ok {
		t.Fatal("a completed update must not be replayed")
	}
	write("accepted-0", "6")
	job.Spec.RecoveryMode = "pipeline"
	if _, ok := c.localCut(job, report); ok {
		t.Fatal("pipeline mode must fence the whole attempt")
	}
}

func TestReplacementCountsOnce(t *testing.T) {
	history := events.NewLog()
	history.Append("j-test", "a1", "worker_failed", nil)
	history.Append("j-test", "a1", "stage_replaced", nil)
	var out strings.Builder
	NewMetrics().Write(&out, []store.Job{{ID: "j-test"}}, func(store.Job) (int, bool) {
		return 0, false
	}, history)
	if !strings.Contains(out.String(), `heron_restarts_total{job_id="j-test",reason="worker_failed"} 1`) {
		t.Fatalf("missing local replacement count in %s", out.String())
	}
}
