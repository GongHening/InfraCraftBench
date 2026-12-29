// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package api is the coordinator's HTTP surface.
package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"wren/coord/internal/assign"
	"wren/coord/internal/manifest"
	"wren/coord/internal/metrics"
	"wren/coord/internal/registry"
)

// Server wires the registry, assigner and metrics together.
type Server struct {
	manifest *manifest.Manifest
	registry *registry.Registry
	assigner *assign.Assigner
	metrics  *metrics.Registry
	weights  []int
	journal  *os.File
	mu       sync.Mutex
}

// New creates a server. stateDir receives an append-only assignment journal.
func New(m *manifest.Manifest, weights []int, heartbeatTimeout time.Duration, perBeat int, stateDir string) (*Server, error) {
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		return nil, err
	}
	// TODO(wren-212): replay the journal on startup so a restarted coordinator
	// does not hand every shard out again.
	journal, err := os.OpenFile(filepath.Join(stateDir, "assignments.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	s := &Server{manifest: m, registry: registry.New(heartbeatTimeout), assigner: assign.New(m, weights, perBeat),
		metrics: metrics.New(), weights: weights, journal: journal}
	s.metrics.Gauge("wren_worker_up", "1 when the worker heartbeats.", "worker")
	s.metrics.Counter("wren_shards_assigned_total", "Shards handed to workers.", "src")
	s.metrics.Counter("wren_samples_total", "Samples served by workers (from heartbeats).", "src")
	s.metrics.Counter("wren_workers_lost_total", "Workers declared lost.")
	return s, nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]string{"error": code, "message": message})
}

func (s *Server) record(event string, fields map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fields["event"] = event
	fields["at_unix_ms"] = time.Now().UnixMilli()
	line, _ := json.Marshal(fields)
	_, _ = s.journal.Write(append(line, '\n'))
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { fmt.Fprintln(w, "ok") })
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		io.WriteString(w, s.metrics.Render())
	})
	mux.HandleFunc("GET /v1/workers", s.workers)
	mux.HandleFunc("POST /v1/workers/register", s.register)
	mux.HandleFunc("POST /v1/workers/{id}/heartbeat", s.heartbeat)
	mux.HandleFunc("GET /v1/assignments", s.assignments)
	mux.HandleFunc("GET /v1/config", s.config)
	return mux
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	if s.registry.Up() == 0 {
		http.Error(w, "no live workers", http.StatusServiceUnavailable)
		return
	}
	fmt.Fprintln(w, "ok")
}

func (s *Server) workers(w http.ResponseWriter, r *http.Request) {
	snapshot := s.registry.Snapshot()
	type row struct {
		ID     string `json:"id"`
		Addr   string `json:"addr"`
		State  string `json:"state"`
		Shards int    `json:"shards"`
	}
	rows := make([]row, 0, len(snapshot))
	for _, worker := range snapshot {
		rows = append(rows, row{worker.ID, worker.Addr, worker.State, s.assigner.Pending(worker.ID)})
	}
	writeJSON(w, http.StatusOK, map[string]any{"workers": rows})
}

type registration struct {
	ID        string `json:"id"`
	Addr      string `json:"addr"`
	Tokenizer string `json:"tokenizer"`
	Threads   int    `json:"threads"`
}

func (s *Server) register(w http.ResponseWriter, r *http.Request) {
	var req registration
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req); err != nil || req.ID == "" || req.Addr == "" {
		writeError(w, http.StatusBadRequest, "BAD_REQUEST", "id and addr are required")
		return
	}
	worker := s.registry.Register(req.ID, req.Addr, req.Tokenizer, req.Threads)
	s.metrics.Set("wren_worker_up", 1, req.ID)
	s.record("register", map[string]any{"worker": req.ID, "addr": req.Addr})
	log.Printf("worker %s registered at %s (%s, %d threads)", worker.ID, worker.Addr, worker.Tokenizer, worker.Threads)
	writeJSON(w, http.StatusOK, map[string]any{"registered": true, "heartbeat_seconds": 5})
}

type heartbeat struct {
	Buffered []int    `json:"buffered"`
	Done     [][2]int `json:"done"`
	Served   int64    `json:"served"`
}

func (s *Server) heartbeat(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req heartbeat
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "BAD_REQUEST", err.Error())
		return
	}
	before := s.registry.ServedTotal()
	if !s.registry.Heartbeat(id, req.Served) {
		writeError(w, http.StatusNotFound, "UNKNOWN_WORKER", "register first")
		return
	}
	if delta := s.registry.ServedTotal() - before; delta > 0 {
		s.metrics.Add("wren_samples_total", float64(delta), "all")
	}
	for _, done := range req.Done {
		s.assigner.Complete(id, done[0], done[1])
	}
	// Keep two shards in flight per worker so packing never waits on a heartbeat.
	var units []assign.Unit
	if s.assigner.Pending(id) < 2 {
		units = s.assigner.Next(id)
	}
	for _, unit := range units {
		s.metrics.Add("wren_shards_assigned_total", 1, s.manifest.Sources[unit.Source].Name)
		s.record("assign", map[string]any{"worker": id, "source": unit.Source, "shard": unit.Shard})
	}
	s.registry.SetShards(id, s.assigner.Pending(id))
	if units == nil {
		units = []assign.Unit{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"assign": units})
}

func (s *Server) assignments(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.assigner.Owned())
}

func (s *Server) config(w http.ResponseWriter, r *http.Request) {
	type source struct {
		Name   string `json:"name"`
		Index  int    `json:"index"`
		Shards int    `json:"shards"`
		Weight int    `json:"weight"`
	}
	sources := make([]source, 0, len(s.manifest.Sources))
	for i, src := range s.manifest.Sources {
		sources = append(sources, source{src.Name, src.Index, len(src.Shards), s.weights[i]})
	}
	writeJSON(w, http.StatusOK, map[string]any{"dataset_manifest_sha256": s.manifest.SHA256, "sources": sources})
}

// RunExpiry declares silent workers lost and returns their shards to the queues.
func (s *Server) RunExpiry(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, id := range s.registry.Expire() {
				requeued := s.assigner.Release(id)
				s.metrics.Set("wren_worker_up", 0, id)
				s.metrics.Add("wren_workers_lost_total", 1)
				s.record("lost", map[string]any{"worker": id, "requeued": requeued})
				log.Printf("worker %s lost; %d shards requeued", id, requeued)
			}
		}
	}
}

// Close flushes the journal.
func (s *Server) Close() error { return s.journal.Close() }
