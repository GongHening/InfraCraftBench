// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Message is one chat message.
type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type chatRequest struct {
	Model        string
	Messages     []Message
	MaxTokens    int
	Temperature  float64
	TopP         float64
	Seed         string
	Stream       bool
	IncludeUsage bool
	PromptRef    string
}

type engineCache struct {
	HitBlocks   int    `json:"hit_blocks"`
	OwnerTenant uint64 `json:"owner_tenant"`
}

// engineEvent is one NDJSON line of the engine's /v1/generate stream.
type engineEvent struct {
	Kind               string      `json:"kind"`
	PromptTokens       int         `json:"prompt_tokens"`
	CachedBlocks       int         `json:"cached_blocks"`
	SharedCachedBlocks int         `json:"shared_cached_blocks"`
	CacheOwner         uint64      `json:"cache_owner"`
	BlockTokens        int         `json:"block_tokens"`
	Index              int         `json:"index"`
	TokenID            int         `json:"token_id"`
	Text               string      `json:"text"`
	CompletionTokens   int         `json:"completion_tokens"`
	FinishReason       string      `json:"finish_reason"`
	Status             int         `json:"status"`
	Code               string      `json:"code"`
	Message            string      `json:"message"`
	Cache              engineCache `json:"cache"`
}

// Gateway is one replica of the public API.
type Gateway struct {
	cfg          Config
	keys         *KeyCache
	prompts      *PromptLibrary
	router       *Router
	billing      *BillingClient
	metrics      *Metrics
	engineClient *http.Client
}

// NewGateway wires the replica's components.
func NewGateway(cfg Config) *Gateway {
	metrics := NewMetrics(cfg.Replica)
	return &Gateway{
		cfg:          cfg,
		keys:         NewKeyCache(cfg),
		prompts:      NewPromptLibrary(cfg),
		router:       NewRouter(cfg.Engines),
		billing:      NewBillingClient(cfg, metrics),
		metrics:      metrics,
		engineClient: &http.Client{Timeout: 10 * time.Minute},
	}
}

var allowedFields = map[string]bool{
	"model": true, "messages": true, "max_tokens": true, "temperature": true, "top_p": true,
	"seed": true, "stream": true, "stream_options": true, "lf_prompt_ref": true,
}

func parseChat(body []byte) (chatRequest, error) {
	req := chatRequest{MaxTokens: 64, Temperature: 1, TopP: 1, Seed: "0"}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
		return req, errors.New("body must be a JSON object")
	}
	for name := range fields {
		if !allowedFields[name] {
			return req, fmt.Errorf("unsupported member %q", name)
		}
	}
	if raw, ok := fields["model"]; ok {
		if err := json.Unmarshal(raw, &req.Model); err != nil {
			return req, errors.New("model must be a string")
		}
	}
	raw, ok := fields["messages"]
	if !ok {
		return req, errors.New("messages is required")
	}
	if err := json.Unmarshal(raw, &req.Messages); err != nil {
		return req, errors.New("messages must be an array of {role, content}")
	}
	if len(req.Messages) == 0 || len(req.Messages) > 256 {
		return req, errors.New("messages must hold 1 to 256 items")
	}
	for _, m := range req.Messages {
		if m.Role != "system" && m.Role != "user" && m.Role != "assistant" {
			return req, fmt.Errorf("unsupported role %q", m.Role)
		}
		if strings.ContainsRune(m.Content, 0) {
			return req, errors.New("message content contains NUL")
		}
	}
	if raw, ok := fields["max_tokens"]; ok {
		n, err := strconv.Atoi(string(bytes.TrimSpace(raw)))
		if err != nil || n < 1 || n > 2048 {
			return req, errors.New("max_tokens must be an integer from 1 to 2048")
		}
		req.MaxTokens = n
	}
	if raw, ok := fields["temperature"]; ok {
		v, err := strconv.ParseFloat(string(bytes.TrimSpace(raw)), 64)
		if err != nil || math.IsNaN(v) || v < 0 || v > 2 {
			return req, errors.New("temperature must be a number from 0 to 2")
		}
		req.Temperature = v
	}
	if raw, ok := fields["top_p"]; ok {
		v, err := strconv.ParseFloat(string(bytes.TrimSpace(raw)), 64)
		if err != nil || math.IsNaN(v) || v < 0 || v > 1 {
			return req, errors.New("top_p must be a number from 0 to 1")
		}
		req.TopP = v
	}
	if raw, ok := fields["seed"]; ok {
		text := string(bytes.TrimSpace(raw))
		if _, err := strconv.ParseInt(text, 10, 64); err != nil {
			return req, errors.New("seed must be a signed 64-bit integer")
		}
		req.Seed = text
	}
	if raw, ok := fields["stream"]; ok {
		if err := json.Unmarshal(raw, &req.Stream); err != nil {
			return req, errors.New("stream must be a boolean")
		}
	}
	if raw, ok := fields["stream_options"]; ok {
		var options map[string]json.RawMessage
		if err := json.Unmarshal(raw, &options); err != nil {
			return req, errors.New("stream_options must be an object")
		}
		for name, value := range options {
			if name != "include_usage" {
				return req, fmt.Errorf("unsupported stream option %q", name)
			}
			if err := json.Unmarshal(value, &req.IncludeUsage); err != nil {
				return req, errors.New("include_usage must be a boolean")
			}
		}
	}
	if raw, ok := fields["lf_prompt_ref"]; ok {
		if err := json.Unmarshal(raw, &req.PromptRef); err != nil || !validPromptID(req.PromptRef) {
			return req, errors.New("lf_prompt_ref must be a prompt id")
		}
	}
	return req, nil
}

func validRequestID(id string) bool {
	if len(id) == 0 || len(id) > 64 {
		return false
	}
	for _, c := range id {
		alnum := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
		if !alnum && c != '.' && c != '_' && c != ':' && c != '-' {
			return false
		}
	}
	return true
}

func newRequestID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return "lf-" + hex.EncodeToString(b[:])
}

func errorType(status int) string {
	switch status {
	case http.StatusBadRequest, http.StatusMethodNotAllowed:
		return "invalid_request_error"
	case http.StatusUnauthorized:
		return "authentication_error"
	case http.StatusForbidden:
		return "permission_error"
	case http.StatusNotFound:
		return "not_found_error"
	case http.StatusTooManyRequests:
		return "rate_limit_error"
	case http.StatusServiceUnavailable:
		return "unavailable_error"
	default:
		return "server_error"
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func (g *Gateway) fail(w http.ResponseWriter, tenant string, status int, code, message string) {
	if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "1")
	}
	switch status {
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		// The request was refused before any engine took it (lanternfish-api.md §6).
		w.Header().Set("X-LF-Definite", "true")
	}
	writeJSON(w, status, map[string]any{"error": map[string]any{"type": errorType(status), "code": code, "message": message}})
	g.metrics.Request(tenant, strconv.Itoa(status), "")
}

func (g *Gateway) authenticate(w http.ResponseWriter, r *http.Request) (KeyRecord, bool) {
	key, ok := bearer(r)
	if !ok {
		w.Header().Set("WWW-Authenticate", "Bearer")
		g.fail(w, "none", http.StatusUnauthorized, "invalid_api_key", "missing API key")
		return KeyRecord{}, false
	}
	record, err := g.keys.Lookup(key)
	switch {
	case err == nil:
		return record, true
	case errors.Is(err, errRevokedKey):
		w.Header().Set("WWW-Authenticate", "Bearer")
		g.fail(w, "none", http.StatusUnauthorized, "key_revoked", "revoked API key")
	case errors.Is(err, errUnknownKey):
		w.Header().Set("WWW-Authenticate", "Bearer")
		g.fail(w, "none", http.StatusUnauthorized, "invalid_api_key", "unknown API key")
	default:
		w.Header().Set("X-LF-Definite", "true")
		g.fail(w, "none", http.StatusServiceUnavailable, "auth_unavailable", "authentication is unavailable")
	}
	return KeyRecord{}, false
}

func readEvent(reader *bufio.Reader) (engineEvent, error) {
	var event engineEvent
	line, err := reader.ReadBytes('\n')
	if len(bytes.TrimSpace(line)) == 0 {
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		return event, err
	}
	if decodeErr := json.Unmarshal(line, &event); decodeErr != nil {
		return event, decodeErr
	}
	return event, nil
}

func (g *Gateway) dispatch(ctx context.Context, payload []byte, requestID, affinity string) (*http.Response, bool, error) {
	var lastErr error
	for attempt, engine := range g.router.Order(affinity) {
		if attempt >= 2 {
			break
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, engine.URL+"/v1/generate", bytes.NewReader(payload))
		if err != nil {
			return nil, false, err
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-IDD-Request-Id", requestID)
		request.Header.Set("X-LF-Request-Id", requestID)
		request.Header.Set("X-LF-Internal-Token", g.cfg.InternalToken)
		response, err := g.engineClient.Do(request)
		if err != nil {
			// The replica did not answer; the next one in rendezvous order gets the request.
			lastErr = err
			continue
		}
		return response, attempt == 0, nil
	}
	if lastErr == nil {
		lastErr = errors.New("no engine is configured")
	}
	return nil, false, lastErr
}

func usageObject(prompt, completion, cached, shared int) map[string]any {
	return map[string]any{
		"prompt_tokens":         prompt,
		"completion_tokens":     completion,
		"total_tokens":          prompt + completion,
		"prompt_tokens_details": map[string]any{"cached_tokens": cached, "shared_cached_tokens": shared},
	}
}

func chunk(id string, created int64, model string, delta map[string]any, finish any) map[string]any {
	return map[string]any{
		"id": id, "object": "chat.completion.chunk", "created": created, "model": model,
		"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}},
	}
}

func (g *Gateway) report(record KeyRecord, requestID string, req chatRequest, version int64, admitted time.Time, prompt, completion, cached, shared int) {
	event := UsageEvent{
		RequestID:          requestID,
		TenantID:           record.TenantID,
		KeyID:              record.KeyID,
		PricesNano:         record.PricesNano,
		Model:              g.cfg.Model,
		AdmittedMS:         admitted.UnixMilli(),
		PromptTokens:       prompt,
		CompletionTokens:   completion,
		CachedTokens:       cached - shared,
		SharedCachedTokens: shared,
		PromptRef:          req.PromptRef,
		PromptVersion:      version,
	}
	g.billing.Post(event)
}

func (g *Gateway) handleChat(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		g.fail(w, "none", http.StatusMethodNotAllowed, "invalid_request", "use POST")
		return
	}
	record, ok := g.authenticate(w, r)
	if !ok {
		return
	}
	tenant := strconv.FormatInt(record.TenantID, 10)
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, g.cfg.MaxBodyBytes))
	if err != nil {
		g.fail(w, tenant, http.StatusBadRequest, "invalid_request", "request body too large or unreadable")
		return
	}
	req, err := parseChat(body)
	if err != nil {
		g.fail(w, tenant, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	if req.Model != "" && req.Model != g.cfg.Model && req.Model != "sim-7b" {
		g.fail(w, tenant, http.StatusNotFound, "model_not_found", "unknown model "+req.Model)
		return
	}
	requestID := r.Header.Get("X-LF-Request-Id")
	if requestID == "" {
		requestID = newRequestID()
	} else if !validRequestID(requestID) {
		g.fail(w, tenant, http.StatusBadRequest, "invalid_request", "invalid X-LF-Request-Id")
		return
	}
	messages := req.Messages
	var version int64
	if req.PromptRef != "" {
		prompt, err := g.prompts.Get(req.PromptRef)
		if errors.Is(err, errPromptNotFound) {
			g.fail(w, tenant, http.StatusNotFound, "prompt_not_found", "unknown prompt "+req.PromptRef)
			return
		}
		if err != nil {
			w.Header().Set("X-LF-Definite", "true")
			g.fail(w, tenant, http.StatusServiceUnavailable, "overloaded", "prompt library unavailable")
			return
		}
		messages = append([]Message{{Role: "system", Content: prompt.Text}}, req.Messages...)
		version = prompt.Version
	}
	// Reading the body or expanding a prompt may have outlived the initial lease.
	// Keep the same admission record for every attempt, delivery and usage report.
	record, ok = g.authenticate(w, r)
	if !ok {
		return
	}
	admitted := time.Now()
	payload, err := json.Marshal(map[string]any{
		"messages":    messages,
		"max_tokens":  req.MaxTokens,
		"temperature": req.Temperature,
		"top_p":       req.TopP,
		"seed":        req.Seed,
		"lf": map[string]any{
			"tenant_id":      record.TenantID,
			"request_id":     requestID,
			"prompt_ref":     req.PromptRef,
			"prompt_version": version,
			"shared_opt_in":  record.SharedOptIn && version > 0,
		},
	})
	if err != nil {
		g.fail(w, tenant, http.StatusInternalServerError, "internal", "cannot encode the engine request")
		return
	}
	affinity := tenant + "/" + affinityKey(messages)
	response, singleAttempt, err := g.dispatch(r.Context(), payload, requestID, affinity)
	if err != nil {
		g.fail(w, tenant, http.StatusServiceUnavailable, "overloaded", "no engine accepted the request")
		return
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		data, readErr := io.ReadAll(io.LimitReader(response.Body, 1<<16))
		var engineErr struct {
			Error struct {
				Code     string `json:"code"`
				Message  string `json:"message"`
				Definite bool   `json:"definite"`
			} `json:"error"`
		}
		decodeErr := json.Unmarshal(data, &engineErr)
		switch response.StatusCode {
		case http.StatusBadRequest:
			g.fail(w, tenant, http.StatusBadRequest, "invalid_request", engineErr.Error.Message)
		case http.StatusServiceUnavailable:
			if singleAttempt && readErr == nil && decodeErr == nil && engineErr.Error.Code == "overloaded" && engineErr.Error.Definite {
				w.Header().Set("X-LF-Definite", "true")
			}
			g.fail(w, tenant, http.StatusServiceUnavailable, "overloaded", "engine busy")
		default:
			g.fail(w, tenant, http.StatusInternalServerError, "internal", "engine failure")
		}
		return
	}
	reader := bufio.NewReader(response.Body)
	first, err := readEvent(reader)
	if err != nil || first.Kind != "start" {
		g.fail(w, tenant, http.StatusInternalServerError, "internal", "engine did not start the request")
		return
	}
	if first.BlockTokens <= 0 || first.CachedBlocks < 0 || first.SharedCachedBlocks < 0 ||
		first.CachedBlocks > first.PromptTokens/first.BlockTokens ||
		first.SharedCachedBlocks > first.CachedBlocks ||
		(first.SharedCachedBlocks > 0 && (!record.SharedOptIn || version <= 0)) {
		g.fail(w, tenant, http.StatusInternalServerError, "internal", "invalid engine cache counts")
		return
	}
	cached := first.CachedBlocks * first.BlockTokens
	shared := first.SharedCachedBlocks * first.BlockTokens
	w.Header().Set("X-LF-Request-Id", requestID)
	w.Header().Set("X-LF-Replica", g.cfg.Replica)
	id := "chatcmpl-" + requestID
	created := time.Now().Unix()
	model := g.cfg.Model
	if req.Stream {
		g.stream(w, reader, record, requestID, req, version, admitted, id, created, model, first.PromptTokens, cached, shared, affinity)
		return
	}
	var text strings.Builder
	for {
		event, err := readEvent(reader)
		if err != nil {
			g.fail(w, tenant, http.StatusInternalServerError, "internal", "engine stream ended early")
			return
		}
		switch event.Kind {
		case "token":
			text.WriteString(event.Text)
		case "done":
			writeJSON(w, http.StatusOK, map[string]any{
				"id": id, "object": "chat.completion", "created": created, "model": model,
				"choices": []any{map[string]any{
					"index":         0,
					"message":       map[string]any{"role": "assistant", "content": text.String()},
					"finish_reason": event.FinishReason,
				}},
				"usage": usageObject(event.PromptTokens, event.CompletionTokens, cached, shared),
			})
			g.report(record, requestID, req, version, admitted, event.PromptTokens, event.CompletionTokens, cached, shared)
			g.metrics.Request(tenant, "200", affinity)
			return
		case "error":
			status := event.Status
			if status == 0 {
				status = http.StatusInternalServerError
			}
			g.fail(w, tenant, status, "internal", event.Message)
			return
		}
	}
}

func (g *Gateway) stream(w http.ResponseWriter, reader *bufio.Reader, record KeyRecord, requestID string, req chatRequest,
	version int64, admitted time.Time, id string, created int64, model string, prompt, cached, shared int, affinity string) {
	tenant := strconv.FormatInt(record.TenantID, 10)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	send := func(value any) error {
		data, err := json.Marshal(value)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
			return err
		}
		if flusher != nil {
			flusher.Flush()
		}
		return nil
	}
	if send(chunk(id, created, model, map[string]any{"role": "assistant"}, nil)) != nil {
		return
	}
	for {
		event, err := readEvent(reader)
		if err != nil {
			_ = send(map[string]any{"error": map[string]any{"type": "server_error", "code": "internal", "message": "engine stream ended early"}})
			g.metrics.Request(tenant, "500", affinity)
			return
		}
		switch event.Kind {
		case "token":
			if send(chunk(id, created, model, map[string]any{"content": event.Text}, nil)) != nil {
				g.metrics.Request(tenant, "499", affinity)
				return
			}
		case "done":
			_ = send(chunk(id, created, model, map[string]any{}, event.FinishReason))
			if req.IncludeUsage {
				_ = send(map[string]any{
					"id": id, "object": "chat.completion.chunk", "created": created, "model": model,
					"choices": []any{}, "usage": usageObject(event.PromptTokens, event.CompletionTokens, cached, shared),
				})
			}
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			g.report(record, requestID, req, version, admitted, event.PromptTokens, event.CompletionTokens, cached, shared)
			g.metrics.Request(tenant, "200", affinity)
			return
		case "error":
			_ = send(map[string]any{"error": map[string]any{"type": "server_error", "code": event.Code, "message": event.Message}})
			g.metrics.Request(tenant, "500", affinity)
			return
		}
	}
}
