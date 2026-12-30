// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package api implements the public HTTP API of fennel-api.md on top of the engines.
package api

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"fennel/gateway/internal/billing"
	"fennel/gateway/internal/config"
	"fennel/gateway/internal/engine"
	"fennel/gateway/internal/metrics"
	"fennel/gateway/internal/route"
)

// Server is the gateway's HTTP front end.
type Server struct {
	cfg     config.Config
	reg     *route.Registry
	router  *route.Router
	engines *engine.Client
	usage   *billing.Reporter
	metrics *metrics.Metrics
	tenants map[string]string

	inflight sync.Map
}

// New wires a server.
func New(cfg config.Config, reg *route.Registry, router *route.Router, engines *engine.Client, usage *billing.Reporter, m *metrics.Metrics) *Server {
	tenants := map[string]string{}
	for _, t := range cfg.Tenants {
		tenants[t.APIKey] = t.ID
	}
	return &Server{cfg: cfg, reg: reg, router: router, engines: engines, usage: usage, metrics: m, tenants: tenants}
}

// Handler returns the routes of the llm and metrics services.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", s.handleChat)
	mux.HandleFunc("/v1/models", s.handleModels)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", s.handleReady)
	mux.HandleFunc("/metrics", s.handleMetrics)
	return mux
}

type apiError struct {
	status     int
	typ        string
	code       string
	message    string
	definite   bool
	retryAfter int
	// exhausted: every engine that could take the request refused or lost it.
	exhausted bool
	// handoffDone closes when the abandoned recipient of a handoff has answered.
	handoffDone <-chan struct{}
}

func writeError(w http.ResponseWriter, e *apiError) {
	if e.definite {
		w.Header().Set("X-Fennel-Definite", "true")
	}
	if e.retryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(e.retryAfter))
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(e.status)
	body, _ := json.Marshal(map[string]any{"error": map[string]string{"type": e.typ, "code": e.code, "message": e.message}})
	_, _ = w.Write(body)
}

func invalid(code, message string) *apiError {
	return &apiError{status: http.StatusBadRequest, typ: "invalid_request_error", code: code, message: message}
}

func internal(message string) *apiError {
	return &apiError{status: http.StatusInternalServerError, typ: "internal_error", code: "internal", message: message}
}

var requestIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:/@=+-]{1,64}$`)

func newRequestID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "fnl-" + strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return "fnl-" + hex.EncodeToString(b[:])
}

// authenticate returns the tenant of the bearer key.
func (s *Server) authenticate(r *http.Request) (string, bool) {
	auth := r.Header.Get("Authorization")
	if !strings.HasPrefix(auth, "Bearer ") {
		return "", false
	}
	tenant, ok := s.tenants[strings.TrimPrefix(auth, "Bearer ")]
	return tenant, ok
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(r); !ok {
		writeError(w, &apiError{status: http.StatusUnauthorized, typ: "authentication_error", code: "invalid_api_key", message: "invalid API key"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"` + s.cfg.Release + `","object":"model","owned_by":"fennel"}]}`))
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if !s.reg.Fresh(3*time.Second) || s.reg.ReadyCount() < s.cfg.ExpectEngines {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("not ready"))
		return
	}
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	s.metrics.Render(w)
}

// claim marks a request id as in flight; false if it already is.
func (s *Server) claim(id string) bool {
	_, loaded := s.inflight.LoadOrStore(id, struct{}{})
	return !loaded
}

func (s *Server) unclaim(id string) {
	s.inflight.Delete(id)
}
