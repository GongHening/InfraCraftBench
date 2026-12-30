// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package api implements the public OpenAI-subset API and the controller's interface to the router.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"halyard/router/internal/billing"
	"halyard/router/internal/config"
	"halyard/router/internal/metrics"
	"halyard/router/internal/route"
	"halyard/router/internal/simtok"
	"halyard/router/internal/tmpl"
)

const readinessPoll = 250 * time.Millisecond

// Server holds the router's shared state.
type Server struct {
	cfg     *config.Config
	catalog *tmpl.Catalog
	tok     *simtok.Tokenizer
	pool    *route.Pool
	digests *route.DigestIndex
	reg     *metrics.Registry
	billing *billing.Client
	engines *http.Client
	units   *unitStore
	ready   atomic.Bool
}

// New wires a server and takes up the units of an earlier process: their responses, the sessions they belong to and
// the usage events that the ledger has not answered.
func New(cfg *config.Config, catalog *tmpl.Catalog, tok *simtok.Tokenizer, pool *route.Pool,
	digests *route.DigestIndex, reg *metrics.Registry, bill *billing.Client) (*Server, error) {
	units, err := openUnits(filepath.Join(cfg.DataDir, "units"), time.Now())
	if err != nil {
		return nil, fmt.Errorf("billing units: %w", err)
	}
	s := &Server{cfg: cfg, catalog: catalog, tok: tok, pool: pool, digests: digests, reg: reg, billing: bill, units: units,
		engines: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64, IdleConnTimeout: 90 * time.Second}}}
	sessions, events := units.unfinished()
	log.Printf("found %d billing units, %d usage events have no answer", len(units.units), len(events))
	pool.Restore(sessions)
	for _, late := range events {
		s.report(late.unit, late.event)
	}
	reg.Declare("halyard_requests_total", "counter", "Chat completion requests by requested model and outcome.", "model", "release", "outcome")
	reg.Declare("halyard_prompt_tokens_total", "counter", "Prompt tokens of successful requests.", "release")
	reg.Declare("halyard_completion_tokens_total", "counter", "Completion tokens of successful requests.", "release")
	reg.Declare("halyard_prefix_reused_tokens_total", "counter", "Prompt tokens served from the prefix cache.", "release")
	reg.Declare("halyard_rollout_weight", "gauge", "Share of the new sessions in percent, 0 outside of a rollout.", "family", "release")
	reg.DeclareHistogram("halyard_ttft_seconds", "Router-observed time to first token.",
		[]float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10}, "release")
	return s, nil
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", s.handleChat)
	mux.HandleFunc("/v1/models", s.handleModels)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") })
	mux.HandleFunc("/readyz", s.handleReady)
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/admin/v1/routing", s.handleRouting)
	return mux
}

// WatchReadiness marks the router ready once every replica has answered /readyz.
func (s *Server) WatchReadiness(ctx context.Context) {
	client := &http.Client{Timeout: 2 * time.Second}
	unready := func(r *route.Replica) bool {
		resp, err := client.Get(r.URL + "/readyz")
		if err != nil {
			return true
		}
		resp.Body.Close()
		return resp.StatusCode != http.StatusOK
	}
	for slices.ContainsFunc(s.pool.Replicas(), unready) {
		select {
		case <-ctx.Done():
			return
		case <-time.After(readinessPoll):
		}
	}
	s.ready.Store(true)
}

// apiError is an error answer (halyard-api.md Section 5).
type apiError struct {
	Type    string `json:"type"`
	Code    string `json:"code"`
	Message string `json:"message"`
	status  int
}

func newError(status int, code, message string) *apiError {
	kind := "invalid_request_error"
	switch {
	case status == http.StatusUnauthorized:
		kind = "authentication_error"
	case status >= http.StatusInternalServerError || code == "release_unavailable":
		kind = "server_error"
	}
	return &apiError{Type: kind, Code: code, Message: message, status: status}
}

// send answers with the error and returns the outcome for the metrics. An error is definite unless a device may have
// worked for the request, which is what 500 and 502 stand for.
func (e *apiError) send(w http.ResponseWriter) string {
	w.Header().Set("Content-Type", "application/json")
	if e.status != http.StatusInternalServerError && e.status != http.StatusBadGateway {
		w.Header().Set("X-Halyard-Definite", "true")
	}
	if e.status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "1")
	}
	w.WriteHeader(e.status)
	json.NewEncoder(w).Encode(map[string]*apiError{"error": e})
	if e.status >= http.StatusInternalServerError {
		return "server_error"
	}
	return "client_error"
}

func sendJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(value)
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if !s.ready.Load() {
		newError(http.StatusServiceUnavailable, "not_ready", "replicas are loading").send(w)
		return
	}
	io.WriteString(w, "ready")
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	canary := s.pool.Status().Canary
	for _, release := range s.catalog.Releases {
		weight := 0
		if release.Name == canary.Release {
			weight = canary.Weight
		}
		s.reg.Set("halyard_rollout_weight", float64(weight), release.Family, release.Name)
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	s.reg.Write(w)
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(r); !ok {
		newError(http.StatusUnauthorized, "invalid_api_key", "invalid API key").send(w)
		return
	}
	var names []string
	for _, family := range s.catalog.Families {
		names = append(names, family.Alias)
		var adapters []string
		for _, alias := range family.AdapterAliases {
			adapters = append(adapters, alias)
		}
		slices.Sort(adapters)
		names = append(names, adapters...)
	}
	type model struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		OwnedBy string `json:"owned_by"`
	}
	var data []model
	for _, name := range append(names, s.pool.Releases()...) {
		data = append(data, model{ID: name, Object: "model", OwnedBy: "halyard"})
	}
	sendJSON(w, map[string]any{"object": "list", "data": data})
}

func (s *Server) authenticate(r *http.Request) (config.Tenant, bool) {
	key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return config.Tenant{}, false
	}
	return s.cfg.TenantByKey(key)
}

// handleRouting puts a routing of the controller into effect (POST) and shows the current one (both methods).
func (s *Server) handleRouting(w http.ResponseWriter, r *http.Request) {
	if s.cfg.AdminToken == "" || r.Header.Get("Authorization") != "Bearer "+s.cfg.AdminToken {
		newError(http.StatusUnauthorized, "invalid_admin_token", "admin token required").send(w)
		return
	}
	if r.Method == http.MethodPost {
		var next route.Routing
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&next); err != nil {
			newError(http.StatusBadRequest, "invalid_request", err.Error()).send(w)
			return
		}
		err := s.pool.Apply(next)
		if errors.Is(err, route.ErrInvalidRouting) {
			newError(http.StatusBadRequest, "invalid_request", err.Error()).send(w)
			return
		}
		if err != nil {
			newError(http.StatusInternalServerError, "internal", err.Error()).send(w)
			return
		}
	}
	sendJSON(w, s.pool.Status())
}
