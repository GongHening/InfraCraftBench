// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command juniper-router is Juniper's public API: authentication, validation, the registry's
// adapter catalog, dispatch to the engines and translation of their streams.
package main

import (
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// Server holds the router's shared state.
type Server struct {
	cfg          Config
	keys         map[string]Tenant
	pool         *Pool
	metrics      *Metrics
	usage        *Usage
	adapterUsage *adapterUsage
	registrySeen atomic.Bool
	aliases      aliasHistory
	aliasGates   [256]sync.RWMutex
}

func indexTenants(tenants []Tenant) map[string]Tenant {
	keys := make(map[string]Tenant, len(tenants))
	for _, tenant := range tenants {
		keys[tenant.APIKey] = tenant
	}
	return keys
}

// handleUsage reports the caller's usage since the router started (v1 format).
func (s *Server) handleUsage(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.authenticate(r)
	if !ok {
		writeError(w, &apiError{http.StatusUnauthorized, "unauthorized", "missing or unknown API key", false})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "usage", "tenant": tenant.ID, "data": s.usage.Report(tenant.ID)})
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	ready := s.registrySeen.Load() && s.pool.Healthy() > 0
	status := http.StatusOK
	if !ready {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, map[string]any{"ready": ready})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	s.metrics.Write(w, s.pool.Healthy())
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		log.Fatalf("juniper-router: %v", err)
	}
	dataDir := os.Getenv("IDD_DATA_DIR")
	if dataDir == "" {
		log.Fatal("juniper-router: IDD_DATA_DIR is required")
	}
	adapterUsage, err := openAdapterUsage(filepath.Join(dataDir, "juniper", "state"))
	if err != nil {
		log.Fatalf("juniper-router: adapter usage: %v", err)
	}
	server := &Server{
		cfg:          cfg,
		keys:         indexTenants(cfg.Tenants),
		pool:         NewPool(cfg.Engines),
		metrics:      NewMetrics(),
		usage:        NewUsage(),
		adapterUsage: adapterUsage,
	}
	server.pool.Watch()
	go server.awaitRegistry()
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", server.handleChat)
	mux.HandleFunc("/v1/adapters", server.handleAdapters)
	mux.HandleFunc("/v1/adapters/", server.handleAdapters)
	mux.HandleFunc("/v1/usage", server.handleUsage)
	mux.HandleFunc("/v1/usage/adapters", server.handleAdapterUsage)
	mux.HandleFunc("/readyz", server.handleReady)
	mux.HandleFunc("/metrics", server.handleMetrics)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("ok"))
	})
	httpServer := &http.Server{Addr: cfg.Listen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	log.Printf("juniper-router: listening on %s with %d engines", cfg.Listen, len(cfg.Engines))
	log.Fatalf("juniper-router: %v", httpServer.ListenAndServe())
}
