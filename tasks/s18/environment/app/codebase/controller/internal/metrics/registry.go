// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package metrics renders controller metrics in the Prometheus text format.
package metrics

import (
	"fmt"
	"io"
	"sort"
	"sync"
	"time"
)

type jobValues struct {
	step      int
	loss      float64
	lr        float64
	tokens    float64
	saveMs    float64
	hasSave   bool
	evalLoss  float64
	hasEval   bool
	updatedMs int64
}

// Registry stores the latest values pushed by rank 0 of each job.
type Registry struct {
	mu       sync.Mutex
	jobs     map[string]*jobValues
	restarts map[string]int
}

// NewRegistry creates an empty registry.
func NewRegistry() *Registry {
	return &Registry{jobs: map[string]*jobValues{}, restarts: map[string]int{}}
}

// Push records a metrics sample reported for a completed step.
func (r *Registry) Push(jobID string, step int, values map[string]float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	current, ok := r.jobs[jobID]
	if !ok {
		current = &jobValues{}
		r.jobs[jobID] = current
	}
	current.step = step
	current.updatedMs = time.Now().UnixMilli()
	if v, ok := values["loss_global"]; ok {
		current.loss = v
	}
	if v, ok := values["lr"]; ok {
		current.lr = v
	}
	if v, ok := values["tokens"]; ok {
		current.tokens = v
	}
	if v, ok := values["ckpt_save_ms"]; ok {
		current.saveMs = v
		current.hasSave = true
	}
	if v, ok := values["eval_loss"]; ok {
		current.evalLoss = v
		current.hasEval = true
	}
}

// IncRestarts counts an automatic cohort restart.
func (r *Registry) IncRestarts(jobID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.restarts[jobID]++
}

// Render writes all metrics; states counts jobs per lifecycle state.
func (r *Registry) Render(w io.Writer, states map[string]int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ids := make([]string, 0, len(r.jobs))
	for id := range r.jobs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	fmt.Fprintln(w, "# HELP osprey_step Last step reported by rank 0.")
	fmt.Fprintln(w, "# TYPE osprey_step gauge")
	for _, id := range ids {
		fmt.Fprintf(w, "osprey_step{job=%q} %d\n", id, r.jobs[id].step)
	}
	fmt.Fprintln(w, "# TYPE osprey_loss gauge")
	for _, id := range ids {
		fmt.Fprintf(w, "osprey_loss{job=%q} %.4f\n", id, r.jobs[id].loss)
	}
	fmt.Fprintln(w, "# TYPE osprey_lr gauge")
	for _, id := range ids {
		fmt.Fprintf(w, "osprey_lr{job=%q} %g\n", id, r.jobs[id].lr)
	}
	fmt.Fprintln(w, "# TYPE osprey_tokens counter")
	for _, id := range ids {
		fmt.Fprintf(w, "osprey_tokens{job=%q} %.0f\n", id, r.jobs[id].tokens)
	}
	fmt.Fprintln(w, "# TYPE osprey_ckpt_save_ms gauge")
	for _, id := range ids {
		if r.jobs[id].hasSave {
			fmt.Fprintf(w, "osprey_ckpt_save_ms{job=%q} %.1f\n", id, r.jobs[id].saveMs)
		}
	}
	fmt.Fprintln(w, "# TYPE osprey_eval_loss gauge")
	for _, id := range ids {
		if r.jobs[id].hasEval {
			fmt.Fprintf(w, "osprey_eval_loss{job=%q} %.4f\n", id, r.jobs[id].evalLoss)
		}
	}
	fmt.Fprintln(w, "# TYPE osprey_restarts_total counter")
	restartIDs := make([]string, 0, len(r.restarts))
	for id := range r.restarts {
		restartIDs = append(restartIDs, id)
	}
	sort.Strings(restartIDs)
	for _, id := range restartIDs {
		fmt.Fprintf(w, "osprey_restarts_total{job=%q} %d\n", id, r.restarts[id])
	}
	fmt.Fprintln(w, "# TYPE osprey_jobs gauge")
	stateNames := make([]string, 0, len(states))
	for state := range states {
		stateNames = append(stateNames, state)
	}
	sort.Strings(stateNames)
	for _, state := range stateNames {
		fmt.Fprintf(w, "osprey_jobs{state=%q} %d\n", state, states[state])
	}
}
