// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package assign hands shards to workers so that every source keeps flowing.
//
// Sources receive shards in proportion to their configured weights. When every
// shard of a source has been handed out, the source starts its next pass over
// the same shards (a new "epoch" from the coordinator's point of view).
package assign

import (
	"sort"
	"sync"

	"wren/coord/internal/manifest"
)

// Unit is one shard handed to one worker.
type Unit struct {
	Source int    `json:"source"`
	Shard  int    `json:"shard"`
	Path   string `json:"path"`
	Done   bool   `json:"done"`
}

// Assigner is safe for concurrent use.
type Assigner struct {
	mu      sync.Mutex
	m       *manifest.Manifest
	queues  [][]Unit
	weights []int
	credit  []int
	owned   map[string][]Unit
	passes  []int
	perBeat int
}

// New builds per-source queues in manifest order. weights is indexed by source.
func New(m *manifest.Manifest, weights []int, perBeat int) *Assigner {
	a := &Assigner{m: m, weights: weights, credit: make([]int, len(m.Sources)),
		owned: map[string][]Unit{}, passes: make([]int, len(m.Sources)), perBeat: perBeat}
	a.queues = make([][]Unit, len(m.Sources))
	for i := range m.Sources {
		a.refill(i)
	}
	return a
}

func (a *Assigner) refill(source int) {
	for _, shard := range a.m.Sources[source].Shards {
		a.queues[source] = append(a.queues[source], Unit{Source: source, Shard: shard.Index, Path: shard.Path})
	}
}

// pick chooses the source with the largest accumulated credit (weights count
// shards handed out, which is what keeps every source's workers busy).
func (a *Assigner) pick() int {
	best := -1
	total := 0
	for i, w := range a.weights {
		total += w
		if w <= 0 {
			continue
		}
		a.credit[i] += w
		if best < 0 || a.credit[i] > a.credit[best] {
			best = i
		}
	}
	if best >= 0 {
		a.credit[best] -= total
	}
	return best
}

// Next returns up to perBeat new units for worker.
func (a *Assigner) Next(worker string) []Unit {
	a.mu.Lock()
	defer a.mu.Unlock()
	var result []Unit
	for len(result) < a.perBeat {
		source := a.pick()
		if source < 0 {
			break
		}
		if len(a.queues[source]) == 0 {
			a.passes[source]++
			a.refill(source)
		}
		unit := a.queues[source][0]
		a.queues[source] = a.queues[source][1:]
		a.owned[worker] = append(a.owned[worker], unit)
		result = append(result, unit)
	}
	return result
}

// Complete marks a unit as fully packed by its worker.
func (a *Assigner) Complete(worker string, source, shard int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for i := range a.owned[worker] {
		u := &a.owned[worker][i]
		if u.Source == source && u.Shard == shard && !u.Done {
			u.Done = true
			return
		}
	}
}

// Release returns a lost worker's unfinished units to the front of their queues
// so that another worker packs them next. It reports how many were requeued.
func (a *Assigner) Release(worker string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	requeued := 0
	for _, unit := range a.owned[worker] {
		if unit.Done {
			continue
		}
		unit.Done = false
		a.queues[unit.Source] = append([]Unit{unit}, a.queues[unit.Source]...)
		requeued++
	}
	delete(a.owned, worker)
	return requeued
}

// Owned returns a copy of every worker's units, ordered by worker id.
func (a *Assigner) Owned() map[string][]Unit {
	a.mu.Lock()
	defer a.mu.Unlock()
	result := make(map[string][]Unit, len(a.owned))
	keys := make([]string, 0, len(a.owned))
	for k := range a.owned {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		result[k] = append([]Unit(nil), a.owned[k]...)
	}
	return result
}

// Pending counts unfinished units owned by worker.
func (a *Assigner) Pending(worker string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := 0
	for _, u := range a.owned[worker] {
		if !u.Done {
			n++
		}
	}
	return n
}

// Passes reports how many times each source has been restarted.
func (a *Assigner) Passes() []int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]int(nil), a.passes...)
}
