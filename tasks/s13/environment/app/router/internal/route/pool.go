// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package route owns replica membership, the canary coin and cache-affinity placement.
package route

import (
	"errors"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"halyard/router/internal/config"
)

// State of a replica as set by the controller.
type State string

const (
	Active   State = "active"
	Draining State = "draining"
)

// ErrUnknownModel is returned for model names the router does not serve.
var ErrUnknownModel = errors.New("model not found")

// Replica is one engine endpoint.
type Replica struct {
	Name     string
	URL      string
	release  string
	state    State
	inflight atomic.Int64
}

// Inflight returns the number of requests the router has outstanding on the replica.
func (r *Replica) Inflight() int64 { return r.inflight.Load() }

// Acquire and Done bracket one dispatch.
func (r *Replica) Acquire() { r.inflight.Add(1) }

// Done ends one dispatch.
func (r *Replica) Done() { r.inflight.Add(-1) }

// Status is the admin view of a replica.
type Status struct {
	Name     string `json:"name"`
	URL      string `json:"url"`
	Release  string `json:"release"`
	State    State  `json:"state"`
	Inflight int64  `json:"inflight"`
}

// Pool is the replica set plus the canary configuration.
type Pool struct {
	mu       sync.RWMutex
	replicas []*Replica
	byName   map[string]*Replica
	stable   string
	canary   config.Canary
	rngMu    sync.Mutex
	rng      *rand.Rand
}

// NewPool builds the pool from configuration.
func NewPool(cfg *config.Config) *Pool {
	p := &Pool{byName: map[string]*Replica{}, stable: cfg.Stable, canary: cfg.Canary,
		rng: rand.New(rand.NewSource(time.Now().UnixNano()))}
	for _, rc := range cfg.Replicas {
		r := &Replica{Name: rc.Name, URL: rc.URL, release: rc.Release, state: Active}
		p.replicas = append(p.replicas, r)
		p.byName[r.Name] = r
	}
	sort.Slice(p.replicas, func(i, j int) bool { return p.replicas[i].Name < p.replicas[j].Name })
	return p
}

// Served model names. Pinned release names were added to the API for the v2 launch; they share the
// family's canary like the alias does.
var servedModels = map[string]string{
	"sim-7b":         "",
	"sim-7b:support": "support",
	"sim-7b-v1":      "",
	"sim-7b-v2":      "",
}

// Adapter returns the adapter name of a served model ("" for none).
func Adapter(model string) (string, error) {
	adapter, ok := servedModels[model]
	if !ok {
		return "", ErrUnknownModel
	}
	return adapter, nil
}

// PickRelease decides which release serves one request.
func (p *Pool) PickRelease(model string) (string, error) {
	if _, err := Adapter(model); err != nil {
		return "", err
	}
	p.mu.RLock()
	stable, canary := p.stable, p.canary
	p.mu.RUnlock()
	if canary.Release != "" && canary.Weight > 0 {
		p.rngMu.Lock()
		coin := p.rng.Intn(100)
		p.rngMu.Unlock()
		if coin < canary.Weight {
			return canary.Release, nil
		}
	}
	return stable, nil
}

// Stable returns the configured stable release.
func (p *Pool) Stable() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.stable
}

// Eligible lists active replicas of a release.
func (p *Pool) Eligible(release string) []*Replica {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out []*Replica
	for _, r := range p.replicas {
		if r.state == Active && r.release == release {
			out = append(out, r)
		}
	}
	return out
}

// AnyActive lists every active replica except the excluded one; used for the hedged second try.
func (p *Pool) AnyActive(exclude string) []*Replica {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out []*Replica
	for _, r := range p.replicas {
		if r.state == Active && r.Name != exclude {
			out = append(out, r)
		}
	}
	return out
}

// Release returns the configured release of a replica.
func (p *Pool) Release(r *Replica) string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return r.release
}

// SetReplica changes the state and, optionally, the release of a replica.
func (p *Pool) SetReplica(name string, state State, release string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	r, ok := p.byName[name]
	if !ok {
		return errors.New("unknown replica")
	}
	if state != Active && state != Draining {
		return errors.New("state must be active or draining")
	}
	if release != "" {
		if _, _, err := config.SplitRelease(release); err != nil {
			return err
		}
		r.release = release
	}
	r.state = state
	return nil
}

// SetCanary sets the canary release and per-request weight.
func (p *Pool) SetCanary(release string, weight int) error {
	if weight < 0 || weight > 100 {
		return errors.New("weight must be 0..100")
	}
	if release != "" {
		if _, _, err := config.SplitRelease(release); err != nil {
			return err
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.canary = config.Canary{Release: release, Weight: weight}
	return nil
}

// SetStable replaces the stable release (used when a rollout completes).
func (p *Pool) SetStable(release string) error {
	if _, _, err := config.SplitRelease(release); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stable = release
	return nil
}

// Canary returns the canary configuration.
func (p *Pool) Canary() config.Canary {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.canary
}

// Snapshot returns the admin view.
func (p *Pool) Snapshot() []Status {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]Status, 0, len(p.replicas))
	for _, r := range p.replicas {
		out = append(out, Status{Name: r.Name, URL: r.URL, Release: r.release, State: r.state, Inflight: r.Inflight()})
	}
	return out
}

// Replicas returns every replica regardless of state (for digest polling and readiness).
func (p *Pool) Replicas() []*Replica {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return append([]*Replica(nil), p.replicas...)
}
