// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"heron/internal/agentapi"
	"heron/internal/events"
	"heron/internal/store"
)

const (
	bubbleWindow = 10 // steps of the bubble estimate
	stepsKept    = 50
)

var families = []struct{ name, kind string }{
	{"heron_job_state", "gauge"},
	{"heron_attempt", "gauge"},
	{"heron_restarts_total", "counter"},
	{"heron_hang_detections_total", "counter"},
	{"heron_checkpoint_commits_total", "counter"},
	{"heron_last_committed_step", "gauge"},
	{"heron_last_step", "gauge"},
	{"heron_step_duration_seconds", "gauge"},
	{"heron_pipeline_bubble_ratio", "gauge"},
	{"heron_stage_memory_peak_bytes", "gauge"},
	{"heron_stage_progress_age_seconds", "gauge"},
}

type stepTime struct{ duration, busy float64 }

// stageSample is what the agents last reported about one stage of an attempt.
type stageSample struct {
	last    int // newest completed step, -1 before the first
	history map[int]stepTime
	pid     int
	peak    int64
	updated time.Time
	age     float64 // seconds without progress at updated
	phase   string
	peer    *int
}

// progressAge is the time since the stage last made progress.
func (s *stageSample) progressAge() float64 {
	if s.updated.IsZero() {
		return 0
	}
	return s.age + time.Since(s.updated).Seconds()
}

// Metrics keeps the latest telemetry of the stages. It is only an aid to
// observation: counters come from the stored history of the job.
type Metrics struct {
	mu     sync.Mutex
	stages map[string]*[stages]stageSample // by attempt ID
}

// NewMetrics returns an empty table.
func NewMetrics() *Metrics {
	return &Metrics{stages: map[string]*[stages]stageSample{}}
}

// attempt returns the samples of an attempt. The caller holds m.mu.
func (m *Metrics) attempt(id string) *[stages]stageSample {
	samples := m.stages[id]
	if samples == nil {
		samples = &[stages]stageSample{}
		for n := range samples {
			samples[n] = stageSample{last: -1, history: map[int]stepTime{}, phase: "unknown"}
		}
		m.stages[id] = samples
	}
	return samples
}

// Observe takes over a completed step or a periodic sample of a stage.
func (m *Metrics) Observe(r agentapi.StageReport) {
	if r.Stage < 0 || r.Stage >= stages {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	s := &m.attempt(r.AttemptID)[r.Stage]
	if r.Kind == agentapi.ReportSample {
		if r.PID != s.pid { // a replacement starts with its own memory peak
			s.pid, s.peak = r.PID, 0
		}
		s.updated, s.age = time.Now(), r.ProgressAgeMs/1000
		s.phase, s.peer = r.Phase, r.Peer
	} else if r.Step >= s.last {
		s.last = r.Step
		s.history[r.Step] = stepTime{r.StepTimeMs / 1000, r.BusyMs / 1000}
		delete(s.history, r.Step-stepsKept)
	}
	s.peak = max(s.peak, r.PeakRSSBytes)
}

// steps returns how many steps all stages of the current attempt completed, as
// far as this controller has seen them and up to stepsKept.
func (m *Metrics) steps(job store.Job) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	fewest := stepsKept
	for n := range m.attempt(job.AttemptID) {
		fewest = min(fewest, len(m.attempt(job.AttemptID)[n].history))
	}
	return fewest
}

// waitFor describes what every stage was doing when r arrived.
func (m *Metrics) waitFor(job store.Job, r agentapi.StageReport) []map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	rows := []map[string]any{}
	for n := range m.attempt(job.AttemptID) {
		s := &m.attempt(job.AttemptID)[n]
		row := map[string]any{"stage": n, "phase": s.phase, "peer": s.peer, "progress_age_ms": nil}
		if !s.updated.IsZero() {
			row["progress_age_ms"] = int64(1000 * s.progressAge())
		}
		if n == r.Stage && r.Kind == agentapi.ReportExited {
			row["phase"], row["peer"] = "exited", nil
		}
		rows = append(rows, row)
	}
	return rows
}

// bubbleRatio is the idle share of the last steps completed by all stages, or 0
// while the window reaches back before the first step of the attempt. The reports
// of one step arrive one after another, so a stage can be a step ahead of it.
func bubbleRatio(samples *[stages]stageSample) float64 {
	top := samples[0].last
	for n := range samples {
		top = min(top, samples[n].last)
	}
	wall, busy := 0.0, 0.0
	for n := range samples {
		for step := max(0, top-bubbleWindow+1); step <= top; step++ {
			times, ok := samples[n].history[step]
			if !ok {
				return 0
			}
			busy += times.busy
			if n == 0 {
				wall += times.duration
			}
		}
	}
	if wall <= 0 {
		return 0
	}
	return 1 - busy/(stages*wall)
}

// Write renders every family as its TYPE line followed by all its samples.
func (m *Metrics) Write(w io.Writer, jobs []store.Job, latest func(store.Job) (int, bool),
	history func(string) []events.Event) error {
	lines := map[string]*strings.Builder{}
	for _, family := range families {
		lines[family.name] = &strings.Builder{}
		fmt.Fprintf(lines[family.name], "# TYPE %s %s\n", family.name, family.kind)
	}
	for _, job := range jobs {
		add := func(name string, value any, label ...string) {
			extra := ""
			if len(label) == 2 {
				extra = fmt.Sprintf(",%s=%q", label[0], label[1])
			}
			fmt.Fprintf(lines[name], "%s{job_id=%q%s} %v\n", name, job.ID, extra, value)
		}
		restarts, hangs, commits := map[any]int{}, map[any]int{}, 0
		for _, event := range history(job.ID) {
			switch event.Type {
			case "attempt_started":
				if event.Details["automatic"] == true {
					restarts[event.Details["reason"]]++
				}
			case "stage_replaced":
				restarts[workerFailed]++
			case hangDetected:
				hangs[event.Details["reason"]]++
			case committed:
				commits++
			}
		}
		add("heron_job_state", 1, "state", string(job.State))
		add("heron_attempt", job.Attempt)
		for _, reason := range []string{workerFailed, hangDetected} {
			add("heron_restarts_total", restarts[reason], "reason", reason)
		}
		for _, reason := range []string{agentapi.ReasonFrozen, agentapi.ReasonLinkStall} {
			add("heron_hang_detections_total", hangs[reason], "reason", reason)
		}
		add("heron_checkpoint_commits_total", commits)
		newest, ok := latest(job)
		if !ok {
			newest = -1
		}
		add("heron_last_committed_step", newest)
		m.writeStages(add, job)
	}
	for _, family := range families {
		if _, err := io.WriteString(w, lines[family.name].String()); err != nil {
			return err
		}
	}
	return nil
}

func (m *Metrics) writeStages(add func(string, any, ...string), job store.Job) {
	m.mu.Lock()
	defer m.mu.Unlock()
	samples := m.attempt(job.AttemptID)
	for n := range samples {
		s, stage := &samples[n], fmt.Sprint(n)
		add("heron_last_step", s.last, "stage", stage)
		add("heron_step_duration_seconds", s.history[s.last].duration, "stage", stage)
		add("heron_stage_memory_peak_bytes", s.peak, "stage", stage)
		add("heron_stage_progress_age_seconds", s.progressAge(), "stage", stage)
	}
	add("heron_pipeline_bubble_ratio", bubbleRatio(samples))
}
