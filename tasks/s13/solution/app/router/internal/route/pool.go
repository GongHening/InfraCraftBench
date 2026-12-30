// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package route decides which release and which replica serve a request.
package route

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"halyard/router/internal/config"
	"halyard/router/internal/durable"
	"halyard/router/internal/tmpl"
)

// ErrInvalidRouting is returned for a routing that does not fit the catalog or the replicas.
var ErrInvalidRouting = errors.New("invalid routing")

// State of a replica as the controller sets it.
type State string

const (
	Active   State = "active"   // serves its release
	Draining State = "draining" // finishes the requests it has and gets no new ones
	Loading  State = "loading"  // has no requests while its engine changes the release
)

// Canary is the release that is being rolled out and its share of the new sessions in percent.
type Canary struct {
	Release string `json:"release"`
	Weight  int    `json:"weight"`
}

// Placement is the release and the state of one replica.
type Placement struct {
	Release string `json:"release"`
	State   State  `json:"state"`
}

// Routing says which releases are offered and where. The controller numbers its decisions with Revision. Rollback and
// finalize start a new Generation, in which no session has a release yet.
type Routing struct {
	Revision   int64                `json:"revision"`
	Generation int64                `json:"generation"`
	Stable     string               `json:"stable"`
	Canary     Canary               `json:"canary"`
	Replicas   map[string]Placement `json:"replicas"`
}

// Status is the routing in effect with the number of unfinished requests of each replica.
type Status struct {
	Routing
	Inflight map[string]int64 `json:"inflight"`
}

// Replica is one engine endpoint.
type Replica struct {
	Name string
	URL  string

	inflight     atomic.Int64
	avoidedUntil atomic.Int64  // Unix time in ns
	cadence      time.Duration // mean time between two tokens, guarded by Pool.mu
}

// Done ends a request that Reserve has counted.
func (r *Replica) Done() { r.inflight.Add(-1) }

// Pool holds the replicas, the routing and the sessions.
type Pool struct {
	catalog  *tmpl.Catalog
	replicas []*Replica // by name
	file     string     // of the routing
	applying sync.Mutex // serializes Apply

	mu        sync.RWMutex
	routing   Routing // its map is never modified
	sessions  map[string]*session
	nextSweep time.Time
	phase     float64 // of the latest new session, see assign
}

// NewPool takes up the routing that an earlier process has stored. Without one every replica serves the stable
// release of the configuration.
func NewPool(cfg *config.Config, catalog *tmpl.Catalog) (*Pool, error) {
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return nil, err
	}
	p := &Pool{catalog: catalog, file: filepath.Join(cfg.DataDir, "routing.json"),
		sessions: map[string]*session{}, phase: rand.Float64()}
	initial := Routing{Stable: cfg.Stable, Replicas: map[string]Placement{}}
	for _, replica := range cfg.Replicas {
		p.replicas = append(p.replicas, &Replica{Name: replica.Name, URL: replica.URL})
		initial.Replicas[replica.Name] = Placement{cfg.Stable, Active}
	}
	slices.SortFunc(p.replicas, func(a, b *Replica) int { return strings.Compare(a.Name, b.Name) })
	if err := p.check(initial); err != nil {
		return nil, err
	}
	p.routing = initial
	raw, err := os.ReadFile(p.file)
	if errors.Is(err, os.ErrNotExist) {
		return p, nil
	}
	if err != nil {
		return nil, err
	}
	var stored Routing
	if err = json.Unmarshal(raw, &stored); err == nil {
		err = p.check(stored)
	}
	if err != nil {
		// The controller notices the missing revision and sends its routing again.
		log.Printf("the stored routing is not used: %v", err)
		return p, nil
	}
	p.routing = stored
	return p, nil
}

func (p *Pool) check(routing Routing) error {
	known := func(release string) bool {
		_, ok := p.catalog.Lookup(release)
		return ok
	}
	canary := routing.Canary
	if !known(routing.Stable) {
		return fmt.Errorf("%w: stable release %q", ErrInvalidRouting, routing.Stable)
	}
	if canary != (Canary{}) && (!known(canary.Release) || canary.Weight < 0 || canary.Weight > 100) {
		return fmt.Errorf("%w: canary %+v", ErrInvalidRouting, canary)
	}
	for _, r := range p.replicas {
		placement := routing.Replicas[r.Name]
		if !known(placement.Release) || !slices.Contains([]State{Active, Draining, Loading}, placement.State) {
			return fmt.Errorf("%w: replica %s has %+v", ErrInvalidRouting, r.Name, placement)
		}
	}
	return nil
}

// Apply stores a routing and puts it into effect. One that is not newer than the current one changes nothing, so
// repeated and delayed requests of the controller are harmless.
func (p *Pool) Apply(next Routing) error {
	if err := p.check(next); err != nil {
		return err
	}
	p.applying.Lock()
	defer p.applying.Unlock()
	if next.Revision <= p.routing.Revision { // only written under p.applying
		return nil
	}
	data, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if err := durable.Replace(p.file, data, true); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if next.Generation != p.routing.Generation {
		for _, s := range p.sessions {
			s.settle()
		}
		p.sessions = map[string]*session{}
	}
	for _, r := range p.replicas {
		if next.Replicas[r.Name] != p.routing.Replicas[r.Name] {
			// What was observed before says nothing about the replica now.
			r.cadence = 0
			r.avoidedUntil.Store(0)
		}
	}
	p.routing = next
	return nil
}

// Status returns the routing in effect. After a replica has been set to draining its count only falls.
func (p *Pool) Status() Status {
	p.mu.RLock()
	defer p.mu.RUnlock()
	status := Status{Routing: p.routing, Inflight: map[string]int64{}}
	for _, r := range p.replicas {
		status.Inflight[r.Name] = r.inflight.Load()
	}
	return status
}

// Releases returns the releases that a request can name: the stable one and the one being rolled out.
func (p *Pool) Releases() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	releases := []string{p.routing.Stable}
	if canary := p.routing.Canary.Release; canary != "" {
		releases = append(releases, canary)
	}
	return releases
}

// Replicas returns every replica, whatever its state.
func (p *Pool) Replicas() []*Replica { return p.replicas }

// Reserve counts a request on the replica unless the replica no longer takes requests for the release. The answer and
// the count are one step for Apply: a replica that drains gets no request that Status does not show.
func (p *Pool) Reserve(r *Replica, release string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if !p.serves(r, release) {
		return false
	}
	r.inflight.Add(1)
	return true
}

// serves reports whether the replica takes requests for the release. The caller holds p.mu.
func (p *Pool) serves(r *Replica, release string) bool {
	return p.routing.Replicas[r.Name] == Placement{release, Active}
}

func (p *Pool) serving(release string) []*Replica {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var serving []*Replica
	for _, r := range p.replicas {
		if p.serves(r, release) {
			serving = append(serving, r)
		}
	}
	return serving
}
