// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package route owns replica membership, the canary coin and cache-affinity placement.
package route

import (
	"context"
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
	Name           string
	URL            string
	release        string
	state          State
	inflight       atomic.Int64
	unhealthyUntil atomic.Int64
	cadence        time.Duration
}

// Inflight returns the number of requests the router has outstanding on the replica.
func (r *Replica) Inflight() int64 { return r.inflight.Load() }

// Acquire and Done bracket one dispatch.
func (r *Replica) Acquire() { r.inflight.Add(1) }

// Reserve atomically with respect to the controller withdrawing this replica from service.
func (p *Pool) Reserve(r *Replica, release string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if r.state != Active || r.release != release {
		return false
	}
	r.Acquire()
	return true
}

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

type sessionBinding struct {
	pending int
	release string
	seen    time.Time
	canary  config.Canary
	ready   chan struct{}
}

// Called under the pool lock when a tentative choice is settled or retired.
func (b *sessionBinding) wakeWaiters() {
	if b.ready != nil {
		close(b.ready)
		b.ready = nil
	}
}

// Pool is the replica set plus the canary configuration.
type Pool struct {
	mu       sync.RWMutex
	replicas []*Replica
	byName   map[string]*Replica
	stable   string
	canary   config.Canary
	sessions map[string]*sessionBinding
	rng      *rand.Rand
}

// NewPool builds the pool from configuration.
func NewPool(cfg *config.Config) *Pool {
	p := &Pool{sessions: map[string]*sessionBinding{}, byName: map[string]*Replica{}, stable: cfg.Stable, canary: cfg.Canary,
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

// PickRelease resolves a request that needs no admission checks.
func (p *Pool) PickRelease(model string, session ...string) (string, error) {
	var key string
	if len(session) > 0 {
		key = session[0]
	}
	release, finish, err := p.BeginSession(context.Background(), model, key)
	if err == nil {
		finish(true)
	}
	return release, err
}

// BeginSession shares a tentative choice across concurrent admissions. Only
// successful calls create or refresh stickiness. A boundary replaces the map,
// so finishing an older request cannot revive a retired binding.
func (p *Pool) BeginSession(ctx context.Context, model, key string) (string, func(bool), error) {
	if _, err := Adapter(model); err != nil {
		return "", nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if model != "sim-7b" && model != "sim-7b:support" {
		if model != p.stable && model != p.canary.Release {
			return "", nil, ErrUnknownModel
		}
		return model, func(bool) {}, nil
	}
	binding := p.sessions[key]
	// A pending request can still be refused, e.g. for exceeding the context.
	// Across a weight change, wait for its first success or for all candidates
	// to fail. Re-read the map because rollback also wakes these waiters.
	for binding != nil && binding.seen.IsZero() && binding.canary != p.canary {
		if binding.ready == nil {
			binding.ready = make(chan struct{})
		}
		ready := binding.ready
		p.mu.Unlock()
		select {
		case <-ready:
		case <-ctx.Done():
		}
		p.mu.Lock()
		if err := ctx.Err(); err != nil {
			return "", nil, err
		}
		binding = p.sessions[key]
	}
	now := time.Now()
	if binding == nil || (binding.pending == 0 && now.Sub(binding.seen) >= 600*time.Second) {
		release := p.stable
		if p.canary.Release != "" && p.rng.Intn(100) < p.canary.Weight {
			release = p.canary.Release
		}
		if key == "" {
			return release, func(bool) {}, nil
		}
		if len(p.sessions) > 4096 {
			for old, entry := range p.sessions {
				if entry.pending == 0 && now.Sub(entry.seen) >= 600*time.Second {
					delete(p.sessions, old)
				}
			}
		}
		binding = &sessionBinding{release: release, canary: p.canary}
		p.sessions[key] = binding
	}
	binding.pending++
	return binding.release, func(success bool) {
		p.mu.Lock()
		defer p.mu.Unlock()
		binding.pending--
		if success && now.After(binding.seen) {
			binding.seen = now
		}
		if success || binding.pending == 0 {
			binding.wakeWaiters()
		}
		if binding.pending == 0 && binding.seen.IsZero() && p.sessions[key] == binding {
			delete(p.sessions, key)
		}
	}, nil
}

// Stable returns the configured stable release.
func (p *Pool) Stable() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.stable
}

// ServingReleases returns the releases that accept pinned requests in one routing snapshot.
func (p *Pool) ServingReleases() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	releases := []string{p.stable}
	if p.canary.Release != "" && p.canary.Release != p.stable {
		releases = append(releases, p.canary.Release)
	}
	return releases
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
		if r.release != release {
			r.release = release
			r.cadence = 0
			r.unhealthyUntil.Store(0)
		}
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
	if release == "" && p.canary.Release != "" {
		for _, binding := range p.sessions {
			binding.wakeWaiters()
		}
		p.sessions = map[string]*sessionBinding{}
	}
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

// Compare release-token intervals across peers. A slow replica is probed again after a short cooldown.
func (p *Pool) ObserveCadence(r *Replica, delay time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if delay <= 0 || r.state != Active {
		return
	}
	if r.cadence == 0 {
		r.cadence = delay
	} else {
		r.cadence = (r.cadence*7 + delay) / 8
	}
	var best time.Duration
	now := time.Now().UnixNano()
	for _, other := range p.replicas {
		if other != r && other.state == Active && other.release == r.release && other.unhealthyUntil.Load() <= now &&
			other.cadence > 0 && (best == 0 || other.cadence < best) {
			best = other.cadence
		}
	}
	if best > 0 && r.cadence > best*5/2 && r.cadence > 12*time.Millisecond {
		r.Avoid(5 * time.Second)
	}
}
