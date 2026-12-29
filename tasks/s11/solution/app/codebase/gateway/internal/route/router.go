// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package route

import (
	"hash/fnv"
	"sort"
	"sync"
)

// blockTokens is the KV block size used to estimate whether a replica can hold a prompt.
const blockTokens = 16 // Legacy estimate for callers without a device heartbeat.

// bytesPerToken is a conservative prompt-size estimate (the gateway does not tokenize).
const bytesPerToken = 4

// Router picks the replica with the fewest outstanding requests, preferring the replica that a
// prompt hash maps to (prefix-cache affinity) among equally loaded ones.
type Router struct {
	reg *Registry

	mu          sync.Mutex
	outstanding map[string]int
}

// NewRouter wraps a registry.
func NewRouter(reg *Registry) *Router {
	return &Router{reg: reg, outstanding: map[string]int{}}
}

// AffinityKey hashes the first bytes of a prompt.
func AffinityKey(prompt string) uint64 {
	h := fnv.New64a()
	if len(prompt) > 2048 {
		prompt = prompt[:2048]
	}
	_, _ = h.Write([]byte(prompt))
	return h.Sum64()
}

// EstimateBlocks is the number of KV blocks a prompt of promptBytes bytes needs at most.
func EstimateBlocks(promptBytes int) int {
	return promptBytes/bytesPerToken/blockTokens + 1
}

// Pick returns a ready replica that is not excluded.
func (rt *Router) Pick(exclude map[string]bool, affinity uint64, promptBytes int) (Replica, bool) {
	replicas, _ := rt.reg.Snapshot()
	candidates := make([]Replica, 0, len(replicas))
	for _, rep := range replicas {
		if rep.Ready && !exclude[rep.Node] {
			candidates = append(candidates, rep)
		}
	}
	if len(candidates) == 0 {
		return Replica{}, false
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].Node < candidates[j].Node })
	rt.mu.Lock()
	defer rt.mu.Unlock()
	best := -1
	bestScore := 0
	preferred := int(affinity % uint64(len(candidates)))
	for i, rep := range candidates {
		score := 4*rt.outstanding[rep.Node] + rep.Waiting
		if rep.BlockTokens > 0 && rep.FreeBlocks > 0 && rep.FreeBlocks < (promptBytes/bytesPerToken+rep.BlockTokens-1)/rep.BlockTokens {
			score += 1000
		}
		if i == preferred {
			score--
		}
		if best < 0 || score < bestScore {
			best, bestScore = i, score
		}
	}
	return candidates[best], true
}

// Acquire and Release count requests in flight per replica.
func (rt *Router) Acquire(node string) {
	rt.mu.Lock()
	rt.outstanding[node]++
	rt.mu.Unlock()
}

// Release undoes Acquire.
func (rt *Router) Release(node string) {
	rt.mu.Lock()
	if rt.outstanding[node] > 0 {
		rt.outstanding[node]--
	}
	rt.mu.Unlock()
}
