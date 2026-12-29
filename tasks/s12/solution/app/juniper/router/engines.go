// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"encoding/json"
	"hash/fnv"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Engine is the engine process of one device node.
type Engine struct {
	Node    string
	URL     string
	healthy atomic.Bool
	state   atomic.Pointer[engineState]
	active  atomic.Int64
	// Protected by Pool.placement, including dispatches in transit.
	long  map[string]int
	loans int
	// seen records a successful probe; recovered is when the engine last became healthy again
	// after having been healthy and then unreachable or not ready (UnixNano, 0 if never).
	seen      atomic.Bool
	down      atomic.Int64
	recovered atomic.Int64
}

// recoveryOutage is the shortest unavailability treated as an outage; a missed probe is not one.
const recoveryOutage = 3 * time.Second

// recoveryWindow is how long a recovered engine receives a share of adapter requests even for
// adapters resident elsewhere, so that a node that comes back is put to work again.
const recoveryWindow = 60 * time.Second

// recoveryShare sends one adapter request in recoveryShare to a recovered engine during its window.
const recoveryShare = 4

func (e *Engine) setHealthy(ok bool) {
	now := time.Now()
	was := e.healthy.Load()
	switch {
	case !ok && was:
		e.down.Store(now.UnixNano())
	case ok && !was && e.seen.Load() && now.Sub(time.Unix(0, e.down.Load())) >= recoveryOutage:
		e.recovered.Store(now.UnixNano())
	}
	if ok {
		e.seen.Store(true)
	}
	e.healthy.Store(ok)
}

func (e *Engine) recovering(now time.Time) bool {
	at := e.recovered.Load()
	return at != 0 && now.Sub(time.Unix(0, at)) < recoveryWindow
}

type engineState struct {
	Ready       bool     `json:"ready"`
	StepRatio   int      `json:"step_ratio_percent"`
	Cached      []string `json:"cached"`
	ColdBlocked bool     `json:"cold_blocked"`
	Adapters    []struct {
		Release string `json:"release"`
		Loaded  bool   `json:"loaded"`
	} `json:"adapters"`
}

// Pool routes by residency, observed slowdown and outstanding admission claims.
type Pool struct {
	placement sync.Mutex
	engines []*Engine
	next    atomic.Uint64
	client  *http.Client
}

// NewPool creates the pool; engines start healthy and the health loop corrects that.
func NewPool(refs []EngineRef) *Pool {
	pool := &Pool{client: &http.Client{Timeout: 2 * time.Second}}
	for _, ref := range refs {
		engine := &Engine{Node: ref.Node, URL: ref.URL}
		engine.healthy.Store(true)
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

// Run probes every engine every two seconds until stop is closed.
func (p *Pool) Run(stop <-chan struct{}) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		var probes sync.WaitGroup
		for _, engine := range p.engines {
			probes.Add(1)
			go func(engine *Engine) {
				defer probes.Done()
				p.probe(engine)
			}(engine)
		}
		probes.Wait()
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
	}
}

// Pick returns the next healthy engine in round-robin order that is not in exclude.
func (p *Pool) Pick(exclude map[string]bool) *Engine {
	count := len(p.engines)
	for i := 0; i < count; i++ {
		engine := p.engines[int(p.next.Add(1)-1)%count]
		if engine.healthy.Load() && !exclude[engine.Node] {
			return engine
		}
	}
	return nil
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
				state != nil && !state.ColdBlocked && state.StepRatio < 250 {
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
			if state.StepRatio >= 250 && start%32 != 0 {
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
					if adapter.Loaded && adapter.Release == release {
						resident = true
						penalty -= 70
						break
					}
				}
				if !resident && state.ColdBlocked {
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

// Claim the expected slot before starting HTTP. Long streams that share a release can
// batch, but additional distinct releases must spread even if one node cached them all.
// A short stream may need to borrow a slot, so distribute concurrent loans as well.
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
			if !e.healthy.Load() || exclude[e.Node] || (state != nil && (state.ColdBlocked || state.StepRatio >= 250)) {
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
		if chosen.long == nil {
			chosen.long = make(map[string]int)
		}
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

type engineBody struct {
	io.ReadCloser
	finish func()
	once   sync.Once
}

func (b *engineBody) Close() error {
	b.once.Do(b.finish)
	return b.ReadCloser.Close()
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
