// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"hash/fnv"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"
)

// Router orders engines by rendezvous hashing of an affinity key, so that requests that start
// with the same leading message reach the replica that already caches their prefix.
type Router struct {
	mu      sync.RWMutex
	engines []EngineAddr
	healthy map[string]bool
	client  *http.Client
}

// NewRouter starts with every engine marked healthy.
func NewRouter(engines []EngineAddr) *Router {
	r := &Router{engines: engines, healthy: make(map[string]bool), client: &http.Client{Timeout: time.Second}}
	for _, e := range engines {
		r.healthy[e.URL] = true
	}
	return r
}

func affinityKey(messages []Message) string {
	h := fnv.New32a()
	if len(messages) > 0 {
		_, _ = h.Write([]byte(messages[0].Content))
	}
	return strconv.FormatUint(uint64(h.Sum32()), 16)
}

func score(key, node string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(node))
	return h.Sum64()
}

// Order returns all engines in preference order for the key, healthy engines first.
func (r *Router) Order(key string) []EngineAddr {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ordered := make([]EngineAddr, len(r.engines))
	copy(ordered, r.engines)
	sort.SliceStable(ordered, func(i, j int) bool {
		hi, hj := r.healthy[ordered[i].URL], r.healthy[ordered[j].URL]
		if hi != hj {
			return hi
		}
		return score(key, ordered[i].Node) > score(key, ordered[j].Node)
	})
	return ordered
}

// Healthy counts engines whose last health check succeeded.
func (r *Router) Healthy() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := 0
	for _, ok := range r.healthy {
		if ok {
			n++
		}
	}
	return n
}

func (r *Router) snapshot() []EngineAddr {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]EngineAddr, len(r.engines))
	copy(out, r.engines)
	return out
}

// HealthLoop polls /healthz of every engine.
func (r *Router) HealthLoop(interval time.Duration) {
	for {
		for _, e := range r.snapshot() {
			ok := false
			response, err := r.client.Get(e.URL + "/healthz")
			if err == nil {
				ok = response.StatusCode == http.StatusOK
				response.Body.Close()
			}
			r.mu.Lock()
			r.healthy[e.URL] = ok
			r.mu.Unlock()
		}
		time.Sleep(interval)
	}
}
