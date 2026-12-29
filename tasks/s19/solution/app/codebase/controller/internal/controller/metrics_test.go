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
	m.Observe(agentapi.StageReport{JobID: "j-1", Stage: 2, Step: 7, StepTimeMs: 812.5, PeakRSSBytes: 1024})
	history := events.NewLog()
	history.Append("j-1", "a2", "attempt_started", map[string]any{"automatic": true, "reason": "worker_failed"})
	var out strings.Builder
	m.Write(&out, []store.Job{{ID: "j-1", State: store.Running}}, func(store.Job) (int, bool) { return 5, true }, history)
	text := out.String()
	for _, want := range []string{
		`heron_job_state{job_id="j-1",state="RUNNING"} 1`,
		`heron_step_duration_seconds{job_id="j-1",stage="2"} 0.8125`,
		`heron_restarts_total{job_id="j-1",reason="worker_failed"} 1`,
		`heron_last_committed_step{job_id="j-1"} 5`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in\n%s", want, text)
		}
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
