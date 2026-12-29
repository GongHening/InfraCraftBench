// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package server

import (
	"encoding/json"
	"net"
	"net/http"
)

// Admin serves /healthz, /readyz, /metrics and <prefix>/stats.
type Admin struct {
	S      *Server
	Prefix string
	// Extra lets deeper tasks add handlers (for example the snapshot endpoint).
	Extra func(mux *http.ServeMux)
	// StatsExtra adds fields to the stats JSON.
	StatsExtra func(m map[string]any)
}

func (a *Admin) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !a.S.Ready() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ready\n"))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		live, used, _ := a.S.cfg.Engine.Stats()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		a.S.cfg.Metrics.Write(w, a.S.cfg.Schema, live, used)
	})
	mux.HandleFunc("GET "+a.Prefix+"/stats", func(w http.ResponseWriter, r *http.Request) {
		live, used, capacity := a.S.cfg.Engine.Stats()
		m := map[string]any{
			"live_keys":      live,
			"used_bytes":     used,
			"capacity_bytes": capacity,
			"connections":    a.S.cfg.Metrics.connections.Load(),
		}
		if a.StatsExtra != nil {
			a.StatsExtra(m)
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(m)
	})
	if a.Extra != nil {
		a.Extra(mux)
	}
	return mux
}

func (a *Admin) Serve(ln net.Listener) error {
	srv := &http.Server{Handler: a.Handler()}
	return srv.Serve(ln)
}
