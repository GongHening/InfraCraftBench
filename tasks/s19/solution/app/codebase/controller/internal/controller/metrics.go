// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package controller

import (
	"fmt"
	"heron/internal/agentapi"
	"heron/internal/events"
	"heron/internal/store"
	"io"
	"sync"
	"time"
)

type stepMetric struct{ duration, busy float64 }
type stageSample struct {
	last    int
	pid     int
	history map[int]stepMetric
	peak    int64
	updated time.Time
	age     float64
	phase   string
	peer    *int
}
type Metrics struct {
	mu     sync.Mutex
	stages map[string]map[int]*stageSample
}

func NewMetrics() *Metrics { return &Metrics{stages: map[string]map[int]*stageSample{}} }
func (m *Metrics) Observe(r agentapi.StageReport) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := r.JobID + "/" + r.AttemptID
	if m.stages[key] == nil {
		m.stages[key] = map[int]*stageSample{}
	}
	s := m.stages[key][r.Stage]
	if s == nil {
		s = &stageSample{last: -1, history: map[int]stepMetric{}, phase: "init"}
		m.stages[key][r.Stage] = s
	}
	if r.Kind == "sample" && r.PID != 0 && r.PID != s.pid {
		s.pid, s.peak = r.PID, 0
	}
	if r.PeakRSSBytes > s.peak {
		s.peak = r.PeakRSSBytes
	}
	if r.Kind == "sample" {
		s.updated = time.Now()
		s.age = r.ProgressAgeMs / 1000
		s.phase = r.Phase
		s.peer = r.Peer
		return
	}
	if r.Step < s.last {
		return
	}
	s.last = r.Step
	s.history[r.Step] = stepMetric{r.StepTimeMs / 1000, r.BusyMs / 1000}
	delete(s.history, r.Step-50)
}
func (m *Metrics) waitFor(job store.Job, r agentapi.StageReport) []map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := []map[string]any{}
	for n := 0; n < stages; n++ {
		row := map[string]any{"stage": n, "phase": "unknown", "peer": nil, "progress_age_ms": nil}
		if s := m.stages[job.ID+"/"+job.AttemptID][n]; s != nil && !s.updated.IsZero() {
			row["phase"] = s.phase
			row["peer"] = s.peer
			row["progress_age_ms"] = int64(1000 * (s.age + time.Since(s.updated).Seconds()))
		}
		if n == r.Stage && r.Kind == agentapi.ReportExited {
			row["phase"] = "exited"
		}
		result = append(result, row)
	}
	return result
}
func (m *Metrics) Write(w io.Writer, jobs []store.Job, latest func(store.Job) (int, bool), log *events.Log) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, name := range []string{"heron_job_state", "heron_attempt", "heron_last_committed_step", "heron_last_step", "heron_step_duration_seconds", "heron_pipeline_bubble_ratio", "heron_stage_memory_peak_bytes", "heron_stage_progress_age_seconds"} {
		fmt.Fprintf(w, "# TYPE %s gauge\n", name)
	}
	for _, name := range []string{"heron_restarts_total", "heron_checkpoint_commits_total", "heron_hang_detections_total"} {
		fmt.Fprintf(w, "# TYPE %s counter\n", name)
	}
	for _, job := range jobs {
		id := job.ID
		counts := map[string]int{}
		history, _ := log.Page(id, 0, 1<<30)
		for _, e := range history {
			switch e.Type {
			case "attempt_started":
				if auto, ok := e.Details["automatic"].(bool); ok && auto {
					counts[fmt.Sprint(e.Details["reason"])]++
				}
			case "stage_replaced":
				counts["worker_failed"]++
			case "hang_detected":
				counts[fmt.Sprint(e.Details["reason"])]++
			case "checkpoint_committed":
				counts["commits"]++
			}
		}
		fmt.Fprintf(w, "heron_job_state{job_id=%q,state=%q} 1\nheron_attempt{job_id=%q} %d\n", id, job.State, id, job.Attempt)
		for _, reason := range []string{"worker_failed", "hang_detected"} {
			fmt.Fprintf(w, "heron_restarts_total{job_id=%q,reason=%q} %d\n", id, reason, counts[reason])
		}
		for _, reason := range []string{"process_frozen", "link_stall"} {
			fmt.Fprintf(w, "heron_hang_detections_total{job_id=%q,reason=%q} %d\n", id, reason, counts[reason])
		}
		last := -1
		if n, ok := latest(job); ok {
			last = n
		}
		fmt.Fprintf(w, "heron_checkpoint_commits_total{job_id=%q} %d\nheron_last_committed_step{job_id=%q} %d\n", id, counts["commits"], id, last)
		samples := m.stages[id+"/"+job.AttemptID]
		top := -1
		if s := samples[0]; s != nil {
			top = s.last
		}
		wall, busy := 0., 0.
		complete := true
		for stage := 0; stage < stages; stage++ {
			s := samples[stage]
			if s == nil {
				s = &stageSample{last: -1}
			}
			age := s.age
			if !s.updated.IsZero() {
				age += time.Since(s.updated).Seconds()
			}
			fmt.Fprintf(w, "heron_last_step{job_id=%q,stage=\"%d\"} %d\nheron_step_duration_seconds{job_id=%q,stage=\"%d\"} %g\nheron_stage_memory_peak_bytes{job_id=%q,stage=\"%d\"} %d\nheron_stage_progress_age_seconds{job_id=%q,stage=\"%d\"} %g\n", id, stage, s.last, id, stage, s.history[s.last].duration, id, stage, s.peak, id, stage, age)
			for step := max(0, top-9); step <= top; step++ {
				v, ok := s.history[step]
				if !ok {
					complete = false
					continue
				}
				busy += v.busy
				if stage == 0 {
					wall += v.duration
				}
			}
		}
		ratio := 0.
		if complete && wall > 0 {
			ratio = 1 - busy/(4*wall)
		}
		fmt.Fprintf(w, "heron_pipeline_bubble_ratio{job_id=%q} %g\n", id, ratio)
	}
}
