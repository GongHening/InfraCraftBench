// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package api implements the public OpenAI-subset API and the router's admin endpoints.
package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"halyard/router/internal/billing"
	"halyard/router/internal/config"
	"halyard/router/internal/metrics"
	"halyard/router/internal/route"
	"halyard/router/internal/simtok"
	"halyard/router/internal/tmpl"
)

const (
	maxContext   = 8192
	maxStops     = 4
	maxStopBytes = 32
	fingerprint  = "halyard-2.3"
)

var tagPattern = regexp.MustCompile(`^[A-Za-z0-9._:/@=+-]{1,64}$`)

// Server holds the router's shared state.
type Server struct {
	cfg     *config.Config
	tok     *simtok.Tokenizer
	pool    *route.Pool
	digests *route.DigestIndex
	reg     *metrics.Registry
	billing *billing.Client
	engines *http.Client
	ready   atomic.Bool
	catalog *tmpl.Catalog
	replay  replayStore
}

// New wires a server.
func New(cfg *config.Config, tok *simtok.Tokenizer, pool *route.Pool, digests *route.DigestIndex,
	reg *metrics.Registry, bill *billing.Client) *Server {
	catalog, err := tmpl.LoadCatalog()
	if err != nil {
		panic(err)
	}
	s := &Server{catalog: catalog, cfg: cfg, tok: tok, pool: pool, digests: digests, reg: reg, billing: bill,
		engines: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64, IdleConnTimeout: 90 * time.Second}}}
	if err := s.replay.init(os.Getenv("IDD_DATA_DIR")); err != nil {
		panic(fmt.Errorf("router replay store: %w", err))
	}
	reg.Declare("halyard_requests_total", "counter", "Chat completion requests by requested model and outcome.", "model", "release", "outcome")
	reg.Declare("halyard_prompt_tokens_total", "counter", "Prompt tokens of successful requests.", "release")
	reg.Declare("halyard_completion_tokens_total", "counter", "Completion tokens of successful requests.", "release")
	reg.Declare("halyard_prefix_reused_tokens_total", "counter", "Prompt tokens served from the prefix cache.", "release")
	reg.Declare("halyard_rollout_weight", "gauge", "New-session rollout weight.", "family", "release")
	reg.DeclareHistogram("halyard_ttft_seconds", "Router-observed time to first token.",
		[]float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10}, "release")
	return s
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", s.handleChat)
	mux.HandleFunc("/v1/models", s.handleModels)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") })
	mux.HandleFunc("/readyz", s.handleReady)
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/admin/v1/canary", s.admin(s.handleCanary))
	mux.HandleFunc("/admin/v1/stable", s.admin(s.handleStable))
	mux.HandleFunc("/admin/v1/replicas", s.admin(s.handleReplicaList))
	mux.HandleFunc("/admin/v1/replicas/", s.admin(s.handleReplica))
	return mux
}

// WatchReadiness marks the router ready once every replica answered /readyz.
func (s *Server) WatchReadiness(ctx context.Context) {
	client := &http.Client{Timeout: 2 * time.Second}
	for !s.ready.Load() {
		all := true
		for _, r := range s.pool.Replicas() {
			resp, err := client.Get(r.URL + "/readyz")
			if err != nil {
				all = false
				continue
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				all = false
			}
		}
		if all {
			s.ready.Store(true)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

type apiError struct {
	Type    string `json:"type"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeError(w http.ResponseWriter, status int, typ, code, message string, definite bool) {
	w.Header().Set("Content-Type", "application/json")
	if definite {
		w.Header().Set("X-Halyard-Definite", "true")
	}
	if status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "1")
	}
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]apiError{"error": {Type: typ, Code: code, Message: message}})
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if !s.ready.Load() {
		writeError(w, http.StatusServiceUnavailable, "server_error", "not_ready", "replicas are loading", true)
		return
	}
	io.WriteString(w, "ready")
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	canary := s.pool.Canary()
	if canary.Release != "" {
		s.reg.Set("halyard_rollout_weight", float64(canary.Weight), config.Family(canary.Release), canary.Release)
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	s.reg.Write(w)
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(r); !ok {
		writeError(w, http.StatusUnauthorized, "authentication_error", "invalid_api_key", "invalid API key", true)
		return
	}
	type model struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		OwnedBy string `json:"owned_by"`
	}
	var ids []string
	for _, family := range s.catalog.Families {
		ids = append(ids, family.Alias)
		firstAdapter := len(ids)
		for _, alias := range family.AdapterAliases {
			ids = append(ids, alias)
		}
		sort.Strings(ids[firstAdapter:])
	}
	ids = append(ids, s.pool.ServingReleases()...)
	data := make([]model, 0, len(ids))
	for _, id := range ids {
		data = append(data, model{ID: id, Object: "model", OwnedBy: "halyard"})
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": data})
}

func (s *Server) authenticate(r *http.Request) (config.Tenant, bool) {
	auth := r.Header.Get("Authorization")
	if !strings.HasPrefix(auth, "Bearer ") {
		return config.Tenant{}, false
	}
	return s.cfg.TenantByKey(strings.TrimPrefix(auth, "Bearer "))
}

type chatRequest struct {
	Model         string          `json:"model"`
	Messages      []tmpl.Message  `json:"messages"`
	MaxTokens     *int            `json:"max_tokens"`
	Temperature   *float64        `json:"temperature"`
	TopP          *float64        `json:"top_p"`
	Seed          json.Number     `json:"seed"`
	Stop          json.RawMessage `json:"stop"`
	Stream        bool            `json:"stream"`
	StreamOptions *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
}

type validated struct {
	req         chatRequest
	maxTokens   int
	temperature float64
	topP        float64
	seed        int64
	stops       []string
}

func parseStops(raw json.RawMessage) ([]string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var one string
	var many []string
	if err := json.Unmarshal(raw, &one); err == nil {
		many = []string{one}
	} else if err := json.Unmarshal(raw, &many); err != nil {
		return nil, errors.New("stop must be a string or a list of strings")
	}
	var distinct []string // The limit counts the strings without their repetitions.
	for _, s := range many {
		if len(s) == 0 || len(s) > maxStopBytes {
			return nil, errors.New("stop strings must have 1 to 32 bytes")
		}
		if !slices.Contains(distinct, s) {
			distinct = append(distinct, s)
		}
	}
	if len(distinct) > maxStops {
		return nil, fmt.Errorf("at most %d stop strings", maxStops)
	}
	return distinct, nil
}

func validate(body []byte) (*validated, error) {
	// The JSON decoder would replace invalid bytes instead of rejecting them.
	if !utf8.Valid(body) {
		return nil, errors.New("the body is not UTF-8")
	}
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.UseNumber()
	var req chatRequest
	if err := dec.Decode(&req); err != nil {
		return nil, fmt.Errorf("malformed JSON: %v", err)
	}
	v := &validated{req: req, maxTokens: 64, topP: 1}
	if req.Model == "" {
		return nil, errors.New("model is required")
	}
	if len(req.Messages) == 0 {
		return nil, errors.New("messages must not be empty")
	}
	if err := tmpl.ValidRoles(req.Messages); err != nil {
		return nil, err
	}
	if req.MaxTokens != nil {
		v.maxTokens = *req.MaxTokens
	}
	if v.maxTokens < 1 || v.maxTokens > 4096 {
		return nil, errors.New("max_tokens must be in 1..4096")
	}
	if req.Temperature != nil {
		v.temperature = *req.Temperature
	}
	if req.TopP != nil {
		v.topP = *req.TopP
	}
	if math.IsNaN(v.temperature) || v.temperature < 0 || v.temperature > 2 || math.IsNaN(v.topP) || v.topP < 0 || v.topP > 1 {
		return nil, errors.New("temperature or top_p out of range")
	}
	if req.Seed != "" {
		seed, err := strconv.ParseInt(req.Seed.String(), 10, 64)
		if err != nil {
			return nil, errors.New("seed must be a signed 64-bit integer")
		}
		v.seed = seed
	}
	stops, err := parseStops(req.Stop)
	if err != nil {
		return nil, err
	}
	v.stops = stops
	return v, nil
}

func requestTag(r *http.Request) (string, error) {
	if tag := r.Header.Get("X-IDD-Request-Id"); tag != "" {
		if !tagPattern.MatchString(tag) {
			return "", errors.New("X-IDD-Request-Id does not match the tag grammar")
		}
		return tag, nil
	}
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "hy-" + hex.EncodeToString(b[:]), nil
}

func (s *Server) admin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.AdminToken == "" || r.Header.Get("Authorization") != "Bearer "+s.cfg.AdminToken {
			writeError(w, http.StatusUnauthorized, "authentication_error", "invalid_admin_token", "admin token required", true)
			return
		}
		next(w, r)
	}
}

func decodeAdmin(r *http.Request, into any) error {
	if r.Method != http.MethodPost {
		return errors.New("POST required")
	}
	return json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(into)
}

func (s *Server) handleCanary(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Release string `json:"release"`
		Weight  int    `json:"weight"`
	}
	if err := decodeAdmin(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", err.Error(), true)
		return
	}
	if err := s.pool.SetCanary(body.Release, body.Weight); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", err.Error(), true)
		return
	}
	json.NewEncoder(w).Encode(s.pool.Canary())
}

func (s *Server) handleStable(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Release string `json:"release"`
	}
	if err := decodeAdmin(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", err.Error(), true)
		return
	}
	if err := s.pool.SetStable(body.Release); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", err.Error(), true)
		return
	}
	json.NewEncoder(w).Encode(map[string]string{"stable": s.pool.Stable()})
}

func (s *Server) handleReplicaList(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.pool.Snapshot())
}

func (s *Server) handleReplica(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/admin/v1/replicas/")
	var body struct {
		State   route.State `json:"state"`
		Release string      `json:"release"`
	}
	if err := decodeAdmin(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", err.Error(), true)
		return
	}
	if err := s.pool.SetReplica(name, body.State, body.Release); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", err.Error(), true)
		return
	}
	json.NewEncoder(w).Encode(s.pool.Snapshot())
}
