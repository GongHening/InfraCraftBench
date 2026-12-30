// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"context"
	"encoding/json"
	"hash/fnv"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

const (
	probeInterval = 250 * time.Millisecond

	// recoveryOutage is the shortest unavailability treated as an outage; a missed probe is not one.
	recoveryOutage = 3 * time.Second

	// recoveryWindow is how long a recovered engine receives a share of adapter requests even for
	// adapters resident elsewhere, so that a node that comes back is put to work again.
	recoveryWindow = 60 * time.Second

	// recoveryShare sends one adapter request in recoveryShare to a recovered engine during its window.
	recoveryShare = 4

	// slowPercent is the Step time, in percent of the modelled one, from which an engine is avoided.
	slowPercent = 250
)

// Engine is the engine process of one device node.
type Engine struct {
	Node   string
	URL    string
	state  atomic.Pointer[engineState]
	active atomic.Int64

	// Protected by Pool.placement, including dispatches in transit.
	long  map[string]int
	loans int

	// Written by setHealthy only, under `change`. seen records a successful probe; recovered is when the engine
	// last became healthy again after having been healthy and then unreachable or not ready (UnixNano, 0 if never).
	change    sync.Mutex
	healthy   atomic.Bool
	seen      bool
	down      time.Time
	recovered atomic.Int64
	// up ends, by giveUp, when the engine has been down for recoveryOutage.
	up     context.Context
	giveUp context.CancelFunc
}

// setHealthy tells whether the engine can take requests, as a probe or a request has just found.
func (e *Engine) setHealthy(ok bool) {
	e.change.Lock()
	defer e.change.Unlock()
	now := time.Now()
	was := e.healthy.Load()
	switch {
	case !ok && was:
		e.down = now
	case !ok && now.Sub(e.down) >= recoveryOutage:
		e.giveUp()
	case ok && !was && e.seen && now.Sub(e.down) >= recoveryOutage:
		e.recovered.Store(now.UnixNano())
	}
	if ok {
		e.seen = true
		if e.up.Err() != nil {
			e.up, e.giveUp = context.WithCancel(context.Background())
		}
	}
	e.healthy.Store(ok)
}

// attach returns a context for a request to the engine. It also ends when the engine stays down, because one that hangs
// or whose node has vanished does not close its connections.
func (e *Engine) attach(ctx context.Context) (context.Context, context.CancelFunc) {
	e.change.Lock()
	defer e.change.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	detach := context.AfterFunc(e.up, cancel)
	return ctx, func() {
		detach()
		cancel()
	}
}

func (e *Engine) recovering(now time.Time) bool {
	at := e.recovered.Load()
	return at != 0 && now.Sub(time.Unix(0, at)) < recoveryWindow
}

// engineState is what the router uses of an engine's GET /v1/state.
type engineState struct {
	Ready     bool     `json:"ready"`
	StepRatio int      `json:"step_ratio_percent"`
	Cached    []string `json:"cached"`
	// SlotsFrozen tells that the engine takes no adapter that it has not loaded.
	SlotsFrozen bool              `json:"slots_frozen"`
	Adapters    []residentAdapter `json:"adapters"`
}

type residentAdapter struct {
	Release string `json:"release"`
}

// Pool routes by residency, observed slowdown and outstanding admission claims.
type Pool struct {
	placement sync.Mutex
	engines   []*Engine
	next      atomic.Uint64
	client    *http.Client
}

// NewPool creates the pool. An engine takes requests after its first successful probe.
func NewPool(refs []EngineRef) *Pool {
	pool := &Pool{client: &http.Client{Timeout: 2 * time.Second}}
	for _, ref := range refs {
		engine := &Engine{Node: ref.Node, URL: ref.URL, long: map[string]int{}}
		engine.up, engine.giveUp = context.WithCancel(context.Background())
		pool.engines = append(pool.engines, engine)
	}
	return pool
}

func (p *Pool) probe(engine *Engine) {
	response, err := p.client.Get(engine.URL + "/v1/state")
	if err != nil {
		engine.setHealthy(false)
		return
	}
	defer response.Body.Close()
	var state engineState
	if response.StatusCode != http.StatusOK || json.NewDecoder(response.Body).Decode(&state) != nil {
		engine.setHealthy(false)
		return
	}
	engine.state.Store(&state)
	engine.setHealthy(state.Ready)
}

// Watch probes every engine for as long as the process lives. One that does not answer delays only its own probes.
func (p *Pool) Watch() {
	for _, engine := range p.engines {
		go func(engine *Engine) {
			for {
				p.probe(engine)
				time.Sleep(probeInterval)
			}
		}(engine)
	}
}

// PickAdapter scores the available engines by observed slowdown, residency, and active traffic.
func (p *Pool) PickAdapter(exclude map[string]bool, release string) *Engine {
	var chosen *Engine
	best := int64(0)
	count := len(p.engines)
	start := p.next.Add(1) - 1
	if release != "" && start%recoveryShare == 0 {
		// Put a node that has just come back to work: residency elsewhere would otherwise keep
		// every adapter request away from it while its slots are free.
		now := time.Now()
		for i := 0; i < count; i++ {
			engine := p.engines[(int(start%uint64(count))+i)%count]
			state := engine.state.Load()
			if engine.healthy.Load() && !exclude[engine.Node] && engine.recovering(now) &&
				state != nil && !state.SlotsFrozen && state.StepRatio < slowPercent {
				return engine
			}
		}
	}
	for i := 0; i < count; i++ {
		engine := p.engines[(int(start%uint64(count))+i)%count]
		if !engine.healthy.Load() || exclude[engine.Node] {
			continue
		}
		penalty := engine.active.Load()
		if state := engine.state.Load(); state != nil {
			// Now and then a slow engine gets a request, which shows whether it is slow still.
			if state.StepRatio >= slowPercent && start%32 != 0 {
				penalty += 1000
			}
			if release != "" {
				h := fnv.New32a()
				_, _ = io.WriteString(h, release+"/"+engine.Node)
				penalty += 100 + int64(h.Sum32()%12)
				for _, cached := range state.Cached {
					if cached == release {
						penalty -= 30
						break
					}
				}
				resident := false
				for _, adapter := range state.Adapters {
					if adapter.Release == release {
						resident = true
						penalty -= 70
						break
					}
				}
				if !resident && state.SlotsFrozen {
					penalty += 2000
				}
			}
		}
		if chosen == nil || penalty < best {
			chosen, best = engine, penalty
		}
	}
	return chosen
}

// claim chooses an engine that is not in exclude and counts the expected slot before the request is sent. It returns
// nil if there is no such engine, otherwise also the function that ends the claim.
//
// Long streams that share a release can batch, but additional distinct releases must spread even if one node cached
// them all. A short stream may need to borrow a slot, so concurrent loans are distributed as well.
func (p *Pool) claim(exclude map[string]bool, release string, stream bool, maxTokens int64) (*Engine, func()) {
	p.placement.Lock()
	defer p.placement.Unlock()
	chosen := p.PickAdapter(exclude, release)
	if chosen == nil {
		return nil, nil
	}
	long := stream && release != "" && maxTokens >= 512
	short := stream && release != "" && maxTokens <= 8
	if long || short {
		for _, e := range p.engines {
			state := e.state.Load()
			if !e.healthy.Load() || exclude[e.Node] || (state != nil && (state.SlotsFrozen || state.StepRatio >= slowPercent)) {
				continue
			}
			if long {
				if e.long[release] != 0 {
					chosen = e
					break
				}
				if len(e.long) < len(chosen.long) {
					chosen = e
				}
			} else if e.loans < chosen.loans {
				chosen = e
			}
		}
	}
	if long {
		chosen.long[release]++
	}
	if short {
		chosen.loans++
	}
	chosen.active.Add(1)
	return chosen, func() {
		p.placement.Lock()
		defer p.placement.Unlock()
		chosen.active.Add(-1)
		if long {
			chosen.long[release]--
			if chosen.long[release] == 0 {
				delete(chosen.long, release)
			}
		}
		if short {
			chosen.loans--
		}
	}
}

// Healthy counts the healthy engines.
func (p *Pool) Healthy() int {
	healthy := 0
	for _, engine := range p.engines {
		if engine.healthy.Load() {
			healthy++
		}
	}
	return healthy
}
