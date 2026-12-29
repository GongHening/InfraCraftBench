// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"fmt"
	"io"
	"sync"

	"heron/internal/agentapi"
	"heron/internal/store"
)

type stageSample struct {
	step       int
	stepTimeMs float64
	busyMs     float64
	peakRSS    int64
}

// Metrics aggregates agent-reported stage samples for the /metrics endpoint.
type Metrics struct {
	mu       sync.Mutex
	stages   map[string]map[int]stageSample
	restarts map[string]int
}

// NewMetrics returns an empty registry.
func NewMetrics() *Metrics {
	return &Metrics{stages: map[string]map[int]stageSample{}, restarts: map[string]int{}}
}

// Observe records the newest sample of a stage.
func (m *Metrics) Observe(r agentapi.StageReport) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stages[r.JobID] == nil {
		m.stages[r.JobID] = map[int]stageSample{}
	}
	m.stages[r.JobID][r.Stage] = stageSample{step: r.Step, stepTimeMs: r.StepTimeMs, busyMs: r.BusyMs,
		peakRSS: r.PeakRSSBytes}
}

// Restart counts one stage restart.
func (m *Metrics) Restart(jobID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.restarts[jobID]++
}

// Write renders the Prometheus text exposition.
func (m *Metrics) Write(w io.Writer, jobs []store.Job, latest func(store.Job) (int, bool)) {
	counts := map[store.State]int{}
	for _, job := range jobs {
		counts[job.State]++
	}
	fmt.Fprintln(w, "# HELP heron_jobs Jobs by state.")
	fmt.Fprintln(w, "# TYPE heron_jobs gauge")
	for _, state := range []store.State{store.Pending, store.Running, store.Succeeded, store.Failed, store.Cancelled} {
		fmt.Fprintf(w, "heron_jobs{state=%q} %d\n", string(state), counts[state])
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	fmt.Fprintln(w, "# HELP heron_step_time_ms Wall time of the last step per stage.")
	fmt.Fprintln(w, "# TYPE heron_step_time_ms gauge")
	for _, job := range jobs {
		for stage := 0; stage < stages; stage++ {
			if sample, ok := m.stages[job.ID][stage]; ok {
				fmt.Fprintf(w, "heron_step_time_ms{job=%q,stage=\"%d\"} %g\n", job.ID, stage, sample.stepTimeMs)
			}
		}
	}
	fmt.Fprintln(w, "# HELP heron_stage_peak_rss_bytes Peak resident memory of the stage process.")
	fmt.Fprintln(w, "# TYPE heron_stage_peak_rss_bytes gauge")
	for _, job := range jobs {
		for stage := 0; stage < stages; stage++ {
			if sample, ok := m.stages[job.ID][stage]; ok {
				fmt.Fprintf(w, "heron_stage_peak_rss_bytes{job=%q,stage=\"%d\"} %d\n", job.ID, stage, sample.peakRSS)
			}
		}
	}
	fmt.Fprintln(w, "# HELP heron_restarts_total Stage restarts.")
	fmt.Fprintln(w, "# TYPE heron_restarts_total counter")
	for _, job := range jobs {
		fmt.Fprintf(w, "heron_restarts_total{job=%q} %d\n", job.ID, m.restarts[job.ID])
	}
	fmt.Fprintln(w, "# HELP heron_last_checkpoint_step Newest checkpointed step.")
	fmt.Fprintln(w, "# TYPE heron_last_checkpoint_step gauge")
	for _, job := range jobs {
		if step, ok := latest(job); ok {
			fmt.Fprintf(w, "heron_last_checkpoint_step{job=%q} %d\n", job.ID, step)
		}
	}
}
