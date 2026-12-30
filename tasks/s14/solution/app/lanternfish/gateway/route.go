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

const healthInterval = time.Second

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

// Healthy counts the engines that are marked healthy.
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

// Mark moves an engine to the front or the back of every order.
func (r *Router) Mark(url string, healthy bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.healthy[url] = healthy
}

// Watch starts polling /healthz of every engine.
func (r *Router) Watch() {
	for _, e := range r.engines {
		go r.watch(e.URL)
	}
}

// watch tolerates one failed poll: a move to another engine costs every tenant its cached prefixes.
func (r *Router) watch(url string) {
	failures := 0
	for {
		if r.answers(url) {
			failures = 0
			r.Mark(url, true)
		} else if failures++; failures > 1 {
			r.Mark(url, false)
		}
		time.Sleep(healthInterval)
	}
}

func (r *Router) answers(url string) bool {
	response, err := r.client.Get(url + "/healthz")
	if err != nil {
		return false
	}
	response.Body.Close()
	return response.StatusCode == http.StatusOK
}
