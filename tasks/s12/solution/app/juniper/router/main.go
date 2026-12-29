// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command juniper-router is Juniper's public API: authentication, validation, the registry's
// adapter catalog, dispatch to the engines and translation of their streams.
package main

import (
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

// Server holds the router's shared state.
type Server struct {
	cfg              Config
	catalog          *Catalog
	pool             *Pool
	usage            *Usage
	adapterUsage     *adapterUsage
	catalogAdmission [256]sync.RWMutex
	aliases          aliasHistory
	metrics          *Metrics
	keys             map[string]Tenant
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
		writeError(w, apiError{http.StatusUnauthorized, "unauthorized", "missing or unknown API key", false})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "usage", "tenant": tenant.ID, "data": s.usage.Report(tenant.ID)})
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if !s.catalog.Ready() || s.pool.Healthy() == 0 {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ready": false})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ready": true, "catalog_revision": strconv.FormatInt(s.catalog.Revision(), 10)})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	s.metrics.Write(w, s.catalog.Revision(), s.pool.Healthy())
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		log.Fatalf("juniper-router: %v", err)
	}
	stop := make(chan struct{})
	catalog := NewCatalog(cfg.RegistryURL, cfg.snapshotTTL())
	go catalog.Run(stop)
	pool := NewPool(cfg.Engines)
	go pool.Run(stop)
	dataDir := os.Getenv("IDD_DATA_DIR")
	if dataDir == "" {
		log.Fatal("juniper-router: IDD_DATA_DIR is required")
	}
	adapterUsage, err := openAdapterUsage(filepath.Join(dataDir, "juniper", "state"))
	if err != nil {
		log.Fatalf("juniper-router: adapter usage: %v", err)
	}
	defer adapterUsage.file.Close()
	server := &Server{cfg: cfg, catalog: catalog, pool: pool, usage: NewUsage(), adapterUsage: adapterUsage, metrics: NewMetrics(), keys: indexTenants(cfg.Tenants)}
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
	if err := httpServer.ListenAndServe(); err != nil {
		close(stop)
		log.Fatalf("juniper-router: %v", err)
	}
}
