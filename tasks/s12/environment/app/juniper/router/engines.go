// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"net/http"
	"sync/atomic"
	"time"
)

// Engine is the engine process of one device node.
type Engine struct {
	Node    string
	URL     string
	healthy atomic.Bool
}

// Pool spreads requests over the healthy engines. Every engine serves the same model and the
// same adapter set, so any healthy engine can take any request.
type Pool struct {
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
	response, err := p.client.Get(engine.URL + "/healthz")
	if err != nil {
		engine.healthy.Store(false)
		return
	}
	response.Body.Close()
	engine.healthy.Store(response.StatusCode == http.StatusOK)
}

// Run probes every engine every two seconds until stop is closed.
func (p *Pool) Run(stop <-chan struct{}) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		for _, engine := range p.engines {
			p.probe(engine)
		}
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
