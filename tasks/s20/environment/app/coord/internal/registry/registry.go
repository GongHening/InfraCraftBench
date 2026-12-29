// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package registry tracks data workers and their liveness.
package registry

import (
	"sort"
	"sync"
	"time"
)

// State values reported by /v1/workers.
const (
	StateUp   = "up"
	StateLost = "lost"
)

// Worker is one registered wren-worker process.
type Worker struct {
	ID        string    `json:"id"`
	Addr      string    `json:"addr"`
	Tokenizer string    `json:"tokenizer"`
	Threads   int       `json:"threads"`
	State     string    `json:"state"`
	Shards    int       `json:"shards"`
	LastSeen  time.Time `json:"-"`
	Served    int64     `json:"-"`
}

// Registry is safe for concurrent use.
type Registry struct {
	mu      sync.Mutex
	workers map[string]*Worker
	timeout time.Duration
	now     func() time.Time
}

// New creates a registry that declares a worker lost after timeout without heartbeats.
func New(timeout time.Duration) *Registry {
	return &Registry{workers: map[string]*Worker{}, timeout: timeout, now: time.Now}
}

// Register adds or refreshes a worker. Re-registration keeps the shard count.
func (r *Registry) Register(id, addr, tokenizer string, threads int) Worker {
	r.mu.Lock()
	defer r.mu.Unlock()
	w, ok := r.workers[id]
	if !ok {
		w = &Worker{ID: id}
		r.workers[id] = w
	}
	w.Addr, w.Tokenizer, w.Threads = addr, tokenizer, threads
	w.State = StateUp
	w.LastSeen = r.now()
	return *w
}

// Heartbeat refreshes a live worker. It reports false for unknown or lost workers,
// which must register again.
func (r *Registry) Heartbeat(id string, served int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	w, ok := r.workers[id]
	if !ok || w.State != StateUp {
		return false
	}
	w.LastSeen = r.now()
	w.Served = served
	return true
}

// SetShards records how many shards the worker currently owns.
func (r *Registry) SetShards(id string, shards int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if w, ok := r.workers[id]; ok {
		w.Shards = shards
	}
}

// Expire marks silent workers lost and returns their ids.
func (r *Registry) Expire() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var lost []string
	deadline := r.now().Add(-r.timeout)
	for id, w := range r.workers {
		if w.State == StateUp && w.LastSeen.Before(deadline) {
			w.State = StateLost
			lost = append(lost, id)
		}
	}
	sort.Strings(lost)
	return lost
}

// Snapshot returns copies of all workers ordered by id.
func (r *Registry) Snapshot() []Worker {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]Worker, 0, len(r.workers))
	for _, w := range r.workers {
		result = append(result, *w)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// Up counts live workers.
func (r *Registry) Up() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, w := range r.workers {
		if w.State == StateUp {
			n++
		}
	}
	return n
}

// ServedTotal sums the last reported served counters of all workers.
func (r *Registry) ServedTotal() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var total int64
	for _, w := range r.workers {
		total += w.Served
	}
	return total
}
