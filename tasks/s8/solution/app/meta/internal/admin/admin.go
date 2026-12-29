// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package admin serves health, metrics and the maintenance API used by latgc.
package admin

import (
	"encoding/json"
	"net/http"
	"strconv"

	"lattice.local/meta/internal/kv"
	"lattice.local/meta/internal/ns"
)

type server struct {
	svc     *ns.Service
	cluster *kv.Cluster
}

// New returns the HTTP handler of one metadata server.
func New(svc *ns.Service, cluster *kv.Cluster) http.Handler {
	s := &server{svc: svc, cluster: cluster}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.healthz)
	mux.HandleFunc("/status", s.status)
	mux.HandleFunc("/metrics", s.metrics)
	mux.HandleFunc("/admin/v1/scan", s.scan)
	mux.HandleFunc("/admin/v1/delete", s.remove)
	mux.HandleFunc("/admin/v1/chunkservers", s.chunkServers)
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *server) healthz(w http.ResponseWriter, r *http.Request) {
	ready := s.svc.Ready()
	code := http.StatusOK
	if !ready {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]bool{"ready": ready})
}

func (s *server) status(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"id":         s.svc.ID,
		"role":       "meta",
		"ready":      s.svc.Ready(),
		"kv_calls":   s.cluster.Calls.Load(),
		"kv_retries": s.cluster.Retries.Load(),
	})
}

func (s *server) metrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	extra := map[string]uint64{
		"lattice_meta_kv_calls":   s.cluster.Calls.Load(),
		"lattice_meta_kv_retries": s.cluster.Retries.Load(),
	}
	sessions, err := s.svc.ActiveSessions()
	if err != nil {
		http.Error(w, "session metrics unavailable", http.StatusServiceUnavailable)
		return
	}
	_, _ = w.Write([]byte(s.svc.Metrics.Text(sessions, extra)))
}

type scanItem struct {
	Key     string `json:"key"`
	Version uint64 `json:"version"`
	Value   string `json:"value"`
}

// scan: GET /admin/v1/scan?shard=N&prefix=P&after=K&limit=L
func (s *server) scan(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	shard, err := strconv.Atoi(q.Get("shard"))
	if err != nil || shard < 0 || shard >= s.cluster.Shards() {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad shard"})
		return
	}
	limit, err := strconv.Atoi(q.Get("limit"))
	if err != nil || limit <= 0 || limit > 4096 {
		limit = 1024
	}
	items, more, err := s.cluster.Scan(shard, q.Get("prefix"), q.Get("after"), limit)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	out := make([]scanItem, 0, len(items))
	for _, it := range items {
		out = append(out, scanItem{Key: it.Key, Version: it.Version, Value: string(it.Value)})
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"items": out, "more": more})
}

// remove: POST /admin/v1/delete?shard=N&key=K&version=V deletes K if unchanged.
func (s *server) remove(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	q := r.URL.Query()
	shard, err1 := strconv.Atoi(q.Get("shard"))
	version, err2 := strconv.ParseUint(q.Get("version"), 10, 64)
	key := q.Get("key")
	if err1 != nil || err2 != nil || key == "" || shard < 0 || shard >= s.cluster.Shards() {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad request"})
		return
	}
	err := s.cluster.Atomic(func(view kv.Store) error {
		_, err := view.Txn(shard, []kv.Cond{{Key: key, Expect: version}}, []kv.Mutation{{Key: key, Delete: true}})
		return err
	})
	switch {
	case kv.IsConditionFailed(err):
		writeJSON(w, http.StatusConflict, map[string]string{"error": "changed"})
	case err != nil:
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
	default:
		writeJSON(w, http.StatusOK, map[string]bool{"deleted": true})
	}
}

func (s *server) chunkServers(w http.ResponseWriter, r *http.Request) {
	out := make([]map[string]string, 0)
	for _, p := range s.svc.ChunkServers() {
		out = append(out, map[string]string{"id": p.ID, "addr": p.Addr(), "http": p.HTTPAddr(), "volume": p.Volume})
	}
	writeJSON(w, http.StatusOK, out)
}
