// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ops

import (
	"encoding/json"
	"net/http"

	"f2ref/internal/prefix"
)

type cacheReporter interface {
	CacheBlocks() int
	RouteState([]prefix.Key) (int, float64)
}

func (a *Admin) cacheView(w http.ResponseWriter, r *http.Request) {
	eng, ok := a.eng.(cacheReporter)
	if !ok || !a.ready() {
		a.unavailable(w, "model not ready")
		return
	}
	if allowed(w, r, http.MethodGet) {
		writeJSON(w, 200, map[string]int{"prefix_cache_blocks": eng.CacheBlocks(), "kv_blocks_used": int(a.m.kvBlocks.Load())})
	}
}

func (a *Admin) routeState(w http.ResponseWriter, r *http.Request) {
	if !allowed(w, r, http.MethodPost) {
		return
	}
	eng, ok := a.eng.(cacheReporter)
	if !ok || !a.ready() {
		writeJSON(w, 200, map[string]bool{"ready": false})
		return
	}
	var keys []prefix.Key
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&keys); err != nil {
		writeError(w, 400, "invalid_request_error", "invalid prefix keys")
		return
	}
	hit, slow := eng.RouteState(keys)
	writeJSON(w, 200, map[string]any{"ready": true, "hit_blocks": hit, "slowdown": slow})
}
