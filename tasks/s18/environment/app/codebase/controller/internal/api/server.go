// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package api implements the controller HTTP API.
package api

import (
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"time"

	"osprey/controller/internal/ckpt"
	"osprey/controller/internal/inventory"
	"osprey/controller/internal/jobs"
	"osprey/controller/internal/launch"
	"osprey/controller/internal/metrics"
	"osprey/controller/internal/wire"
)

// Server bundles controller state behind the HTTP API.
type Server struct {
	store    *jobs.Store
	launcher *launch.Launcher
	catalog  *ckpt.Catalog
	metrics  *metrics.Registry
	inv      *inventory.Inventory
}

// New creates the API server.
func New(store *jobs.Store, launcher *launch.Launcher, catalog *ckpt.Catalog, registry *metrics.Registry,
	inv *inventory.Inventory) *Server {
	return &Server{store: store, launcher: launcher, catalog: catalog, metrics: registry, inv: inv}
}

func writeJSON(w http.ResponseWriter, status int, value interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("write response: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

// Handler returns the routed API.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/jobs", s.submit)
	mux.HandleFunc("GET /v1/jobs", s.list)
	mux.HandleFunc("GET /v1/jobs/{id}", s.get)
	mux.HandleFunc("POST /v1/jobs/{id}/cancel", s.cancel)
	mux.HandleFunc("POST /v1/jobs/{id}/resize", s.resize)
	mux.HandleFunc("GET /v1/jobs/{id}/checkpoints", s.checkpoints)
	mux.HandleFunc("GET /v1/jobs/{id}/events", s.events)
	mux.HandleFunc("POST /internal/jobs/{id}/metrics", s.pushMetrics)
	mux.HandleFunc("POST /internal/jobs/{id}/events", s.pushEvent)
	mux.HandleFunc("POST /internal/jobs/{id}/exits", s.reportExit)
	mux.HandleFunc("GET /metrics", s.renderMetrics)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]interface{}{"ready": true, "workers": len(s.inv.Workers)})
	})
	return accessLog(mux)
}

func accessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		next.ServeHTTP(w, r)
		if r.URL.Path != "/metrics" && r.URL.Path != "/healthz" {
			log.Printf("%s %s %s", r.Method, r.URL.Path, time.Since(started))
		}
	})
}

func jobView(job jobs.Job) map[string]interface{} {
	view := map[string]interface{}{
		"id":                  job.ID,
		"state":               job.State,
		"spec":                job.Spec,
		"restarts":            job.Restarts,
		"last_completed_step": job.LastStep,
		"created_unix_ms":     job.CreatedMs,
		"attempts":            job.Attempts,
	}
	if current := job.Current(); current != nil {
		view["world_size"] = current.WorldSize
		view["attempt"] = current
	} else {
		view["world_size"] = job.Spec.WorldSize
	}
	if job.Reason != "" {
		view["reason"] = job.Reason
	}
	return view
}

func (s *Server) submit(w http.ResponseWriter, r *http.Request) {
	var spec jobs.Spec
	if err := json.NewDecoder(r.Body).Decode(&spec); err != nil {
		writeError(w, http.StatusBadRequest, "invalid job: "+err.Error())
		return
	}
	if err := validateSpec(&spec, len(s.inv.Workers)); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	job, err := s.store.Create(spec)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.store.AddEvent(job.ID, "submitted", "", map[string]interface{}{"world_size": spec.WorldSize})
	go func(id string) {
		if err := s.launcher.Start(id); err != nil {
			log.Printf("start %s: %v", id, err)
			s.store.Update(id, func(j *jobs.Job) {
				j.State = jobs.Failed
				j.Reason = "launch failed: " + err.Error()
			})
			s.store.AddEvent(id, "failed", "", map[string]interface{}{"reason": err.Error()})
		}
	}(job.ID)
	writeJSON(w, http.StatusCreated, jobView(job))
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	all := s.store.List()
	views := make([]map[string]interface{}, 0, len(all))
	for _, job := range all {
		views = append(views, jobView(job))
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"jobs": views})
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	job, ok := s.store.Get(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	writeJSON(w, http.StatusOK, jobView(job))
}

func (s *Server) cancel(w http.ResponseWriter, r *http.Request) {
	job, err := s.launcher.Cancel(r.PathValue("id"))
	if err == jobs.ErrNotFound {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"accepted": true, "state": job.State})
}

func (s *Server) resize(w http.ResponseWriter, r *http.Request) {
	// Elastic resizing needs resharded restore, which the replicated engine cannot do.
	writeError(w, http.StatusNotImplemented, "resize is not supported by this release")
}

func (s *Server) checkpoints(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, ok := s.store.Get(id); !ok {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	list, err := s.catalog.List(id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"checkpoints": list})
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, ok := s.store.Get(id); !ok {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	after := int64(0)
	if raw := r.URL.Query().Get("after"); raw != "" {
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "after must be an integer")
			return
		}
		after = value
	}
	events := s.store.Events(id, after)
	if events == nil {
		events = []jobs.Event{}
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"events": events})
}

type metricsPush struct {
	AttemptID string             `json:"attempt_id"`
	Rank      int                `json:"rank"`
	Step      int                `json:"step"`
	Metrics   map[string]float64 `json:"metrics"`
}

func (s *Server) pushMetrics(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var push metricsPush
	if err := json.NewDecoder(r.Body).Decode(&push); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if _, err := s.store.Update(id, func(j *jobs.Job) {
		if push.Step > j.LastStep {
			j.LastStep = push.Step
		}
	}); err != nil {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	s.metrics.Push(id, push.Step, push.Metrics)
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

type eventPush struct {
	Type      string                 `json:"type"`
	AttemptID string                 `json:"attempt_id"`
	Rank      int                    `json:"rank"`
	Detail    map[string]interface{} `json:"detail"`
}

func (s *Server) pushEvent(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, ok := s.store.Get(id); !ok {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	var push eventPush
	if err := json.NewDecoder(r.Body).Decode(&push); err != nil || push.Type == "" {
		writeError(w, http.StatusBadRequest, "type required")
		return
	}
	s.store.AddEvent(id, push.Type, push.AttemptID, push.Detail)
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) reportExit(w http.ResponseWriter, r *http.Request) {
	var report wire.ExitReport
	if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	report.JobID = r.PathValue("id")
	go s.launcher.HandleExit(report)
	writeJSON(w, http.StatusAccepted, map[string]bool{"ok": true})
}

func (s *Server) renderMetrics(w http.ResponseWriter, r *http.Request) {
	states := map[string]int{}
	for _, job := range s.store.List() {
		states[string(job.State)]++
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	s.metrics.Render(w, states)
}
