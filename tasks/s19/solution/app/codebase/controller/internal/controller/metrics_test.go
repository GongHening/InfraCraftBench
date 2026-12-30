// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"strings"
	"testing"

	"heron/internal/agentapi"
	"heron/internal/events"
	"heron/internal/store"
)

func TestMetricsExposition(t *testing.T) {
	m := NewMetrics()
	jobs := []store.Job{
		{ID: "j-1", State: store.Running, Attempt: 2, AttemptID: "j-1-a2"},
		{ID: "j-2", State: store.Pending},
	}
	m.Observe(agentapi.StageReport{Kind: agentapi.ReportMetrics, AttemptID: "j-1-a2", Stage: 2, Step: 7,
		StepTimeMs: 812.5, PeakRSSBytes: 1024})
	history := func(id string) []events.Event {
		if id != "j-1" {
			return nil
		}
		return []events.Event{
			{Type: "attempt_started", Details: map[string]any{"automatic": false}},
			{Type: "attempt_started", Details: map[string]any{"automatic": true, "reason": workerFailed}},
			{Type: "stage_replaced"},
			{Type: hangDetected, Details: map[string]any{"reason": agentapi.ReasonFrozen}},
			{Type: committed},
		}
	}
	var out strings.Builder
	if err := m.Write(&out, jobs, func(store.Job) (int, bool) { return 5, true }, history); err != nil {
		t.Fatal(err)
	}
	text := out.String()
	for _, want := range []string{
		`heron_job_state{job_id="j-1",state="RUNNING"} 1`,
		`heron_attempt{job_id="j-1"} 2`,
		`heron_step_duration_seconds{job_id="j-1",stage="2"} 0.8125`,
		`heron_last_step{job_id="j-1",stage="1"} -1`,
		`heron_stage_memory_peak_bytes{job_id="j-1",stage="2"} 1024`,
		`heron_restarts_total{job_id="j-1",reason="worker_failed"} 2`,
		`heron_hang_detections_total{job_id="j-1",reason="process_frozen"} 1`,
		`heron_checkpoint_commits_total{job_id="j-1"} 1`,
		`heron_last_committed_step{job_id="j-1"} 5`,
		`heron_restarts_total{job_id="j-2",reason="worker_failed"} 0`,
	} {
		if !strings.Contains(text, want+"\n") {
			t.Errorf("missing %q in\n%s", want, text)
		}
	}
	// The samples of a family follow its TYPE line without interruption.
	family := ""
	for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
		if rest, ok := strings.CutPrefix(line, "# TYPE "); ok {
			family = strings.Fields(rest)[0]
		} else if !strings.HasPrefix(line, family+"{") {
			t.Errorf("sample %q among those of %s", line, family)
		}
	}
}

func TestBubbleRatio(t *testing.T) {
	m := NewMetrics()
	job := store.Job{AttemptID: "a1"}
	for step := 0; step < 12; step++ {
		for stage := 0; stage < stages; stage++ {
			m.Observe(agentapi.StageReport{Kind: agentapi.ReportMetrics, AttemptID: job.AttemptID, Stage: stage,
				Step: step, StepTimeMs: 1000, BusyMs: 250 * float64(stage+1)})
		}
		if got := m.steps(job); got != step+1 {
			t.Fatalf("%d steps after step %d", got, step)
		}
	}
	// Each second 0.25 + 0.5 + 0.75 + 1 of four stage seconds are busy.
	if got := bubbleRatio(m.attempt(job.AttemptID)); got < 0.3749 || got > 0.3751 {
		t.Fatalf("bubble ratio %v, want 0.375", got)
	}
	// The other stages have not reported step 12 yet.
	m.Observe(agentapi.StageReport{Kind: agentapi.ReportMetrics, AttemptID: job.AttemptID, Stage: 0, Step: 12,
		StepTimeMs: 1000, BusyMs: 250})
	if got := bubbleRatio(m.attempt(job.AttemptID)); got < 0.3749 || got > 0.3751 {
		t.Fatalf("bubble ratio %v between the reports of a step, want 0.375", got)
	}
	// An attempt that resumed at step 5 has no full window yet.
	for stage := 0; stage < stages; stage++ {
		m.Observe(agentapi.StageReport{Kind: agentapi.ReportMetrics, AttemptID: "a2", Stage: stage, Step: 5,
			StepTimeMs: 1000, BusyMs: 250})
	}
	if got := bubbleRatio(m.attempt("a2")); got != 0 {
		t.Fatalf("bubble ratio %v of an incomplete window", got)
	}
}

func TestQueryIntBounds(t *testing.T) {
	if got, ok := queryIntFromRaw("", 100, 1, 1000); !ok || got != 100 {
		t.Fatalf("default not applied: %d %v", got, ok)
	}
	if _, ok := queryIntFromRaw("0", 100, 1, 1000); ok {
		t.Fatal("limit 0 accepted")
	}
	if got, ok := queryIntFromRaw("7", 100, 1, 1000); !ok || got != 7 {
		t.Fatalf("limit 7 rejected: %d %v", got, ok)
	}
}
