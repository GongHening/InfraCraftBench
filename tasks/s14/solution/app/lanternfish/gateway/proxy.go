// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"path/filepath"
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

// admission is what a chat request fixes before its dispatch. The engine, the answer and the usage event all use
// this state, whatever an administrator changes while the request runs.
type admission struct {
	eventID   string // names this request alone, unlike the ID that the client may choose
	requestID string
	record    KeyRecord
	tenant    string
	request   chatRequest
	messages  []Message // including the text of the referenced prompt
	version   int64     // of the referenced prompt, 0 without a reference
	at        time.Time
}

// engineEvent is one NDJSON line of the engine's /v1/generate stream.
type engineEvent struct {
	Kind               string `json:"kind"`
	PromptTokens       int    `json:"prompt_tokens"`
	CachedBlocks       int    `json:"cached_blocks"`
	SharedCachedBlocks int    `json:"shared_cached_blocks"`
	BlockTokens        int    `json:"block_tokens"`
	Text               string `json:"text"`
	CompletionTokens   int    `json:"completion_tokens"`
	FinishReason       string `json:"finish_reason"`
	Message            string `json:"message"`
}

// completion is an admitted request that an engine has started.
type completion struct {
	*admission
	model   string
	created int64
	cached  int // prompt tokens read from the cache
	shared  int // the part of them that belongs to the shared namespace
}

// Gateway is one replica of the public API.
type Gateway struct {
	cfg          Config
	control      *controlClient
	keys         *KeyCache
	prompts      *PromptLibrary
	router       *Router
	billing      *BillingClient
	outbox       *Outbox
	metrics      *Metrics
	engineClient *http.Client
}

// NewGateway wires the replica's components.
func NewGateway(cfg Config) (*Gateway, error) {
	metrics := NewMetrics(cfg.Replica)
	billing := NewBillingClient(cfg)
	outbox, err := OpenOutbox(filepath.Join(cfg.DataDir, "usage"), billing.Store, metrics)
	if err != nil {
		return nil, fmt.Errorf("usage outbox: %w", err)
	}
	control := newControlClient(cfg)
	return &Gateway{
		cfg:     cfg,
		control: control,
		keys:    NewKeyCache(control),
		prompts: NewPromptLibrary(control),
		router:  NewRouter(cfg.Engines),
		billing: billing,
		outbox:  outbox,
		metrics: metrics,
		engineClient: &http.Client{
			Timeout: 10 * time.Minute,
			// Engines close the connection after each answer.
			Transport: &http.Transport{
				DialContext:       (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
				DisableKeepAlives: true,
			},
		},
	}, nil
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

func randomID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}

func newRequestID() string {
	return "lf-" + randomID()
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

func errorBody(status int, code, message string) map[string]any {
	return map[string]any{"error": map[string]any{"type": errorType(status), "code": code, "message": message}}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

// fail answers with an error. Every status but 500 states that the request had no effect (lanternfish-api.md §6).
func (g *Gateway) fail(w http.ResponseWriter, tenant string, status int, code, message string) {
	if status != http.StatusInternalServerError {
		w.Header().Set("X-LF-Definite", "true")
	}
	switch status {
	case http.StatusUnauthorized:
		w.Header().Set("WWW-Authenticate", "Bearer")
	case http.StatusServiceUnavailable:
		w.Header().Set("Retry-After", "1")
	}
	writeJSON(w, status, errorBody(status, code, message))
	g.metrics.Request(tenant, strconv.Itoa(status))
}

func (g *Gateway) authenticate(w http.ResponseWriter, r *http.Request) (KeyRecord, bool) {
	key, ok := bearer(r)
	if !ok {
		g.fail(w, "none", http.StatusUnauthorized, "invalid_api_key", "missing API key")
		return KeyRecord{}, false
	}
	record, err := g.keys.Lookup(key)
	switch {
	case err == nil:
		return record, true
	case errors.Is(err, errRevokedKey):
		g.fail(w, "none", http.StatusUnauthorized, "key_revoked", "revoked API key")
	case errors.Is(err, errUnknownKey):
		g.fail(w, "none", http.StatusUnauthorized, "invalid_api_key", "unknown API key")
	default:
		g.fail(w, "none", http.StatusServiceUnavailable, "auth_unavailable", "authentication is unavailable")
	}
	return KeyRecord{}, false
}

// admit checks a chat request, expands its prompt reference and fixes the policy that it runs under.
func (g *Gateway) admit(w http.ResponseWriter, r *http.Request) (*admission, bool) {
	record, ok := g.authenticate(w, r)
	if !ok {
		return nil, false
	}
	tenant := strconv.FormatInt(record.TenantID, 10)
	refuse := func(status int, code, message string) (*admission, bool) {
		g.fail(w, tenant, status, code, message)
		return nil, false
	}
	requestID := r.Header.Get("X-LF-Request-Id")
	if requestID == "" {
		requestID = newRequestID()
	} else if !validRequestID(requestID) {
		return refuse(http.StatusBadRequest, "invalid_request", "invalid X-LF-Request-Id")
	}
	w.Header().Set("X-LF-Request-Id", requestID)
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, g.cfg.MaxBodyBytes))
	if err != nil {
		return refuse(http.StatusBadRequest, "invalid_request", "request body too large or unreadable")
	}
	request, err := parseChat(body)
	if err != nil {
		return refuse(http.StatusBadRequest, "invalid_request", err.Error())
	}
	if request.Model != "" && request.Model != g.cfg.Model && request.Model != "sim-7b" {
		return refuse(http.StatusNotFound, "model_not_found", "unknown model "+request.Model)
	}
	messages, version := request.Messages, int64(0)
	if request.PromptRef != "" {
		prompt, err := g.prompts.Get(request.PromptRef)
		if errors.Is(err, errPromptNotFound) {
			return refuse(http.StatusNotFound, "prompt_not_found", "unknown prompt "+request.PromptRef)
		}
		if err != nil {
			return refuse(http.StatusServiceUnavailable, "overloaded", "the prompt library is unavailable")
		}
		messages = append([]Message{{Role: "system", Content: prompt.Text}}, messages...)
		version = prompt.Version
	}
	// Reading the body and expanding the prompt may have outlived the first lease on the key.
	if record, ok = g.authenticate(w, r); !ok {
		return nil, false
	}
	return &admission{
		eventID:   randomID(),
		requestID: requestID,
		record:    record,
		tenant:    tenant,
		request:   request,
		messages:  messages,
		version:   version,
		at:        time.Now(),
	}, true
}

var errNoEngine = errors.New("no engine accepts connections")

// dispatch sends the request to the first engine that accepts a connection. From then on that engine may execute
// the request, so no later failure moves it to another one.
func (g *Gateway) dispatch(ctx context.Context, a *admission) (*http.Response, error) {
	payload, err := json.Marshal(map[string]any{
		"messages":    a.messages,
		"max_tokens":  a.request.MaxTokens,
		"temperature": a.request.Temperature,
		"top_p":       a.request.TopP,
		"seed":        a.request.Seed,
		"lf": map[string]any{
			"tenant_id":      a.record.TenantID,
			"prompt_ref":     a.request.PromptRef,
			"prompt_version": a.version,
			"shared_opt_in":  a.record.SharedOptIn,
		},
	})
	if err != nil {
		return nil, err
	}
	for _, engine := range g.router.Order(a.tenant + "/" + affinityKey(a.messages)) {
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, engine.URL+"/v1/generate", bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-IDD-Request-Id", a.eventID)
		request.Header.Set("X-LF-Request-Id", a.requestID)
		request.Header.Set("X-LF-Internal-Token", g.cfg.InternalToken)
		response, err := g.engineClient.Do(request)
		var failure *net.OpError
		if err == nil || ctx.Err() != nil || !errors.As(err, &failure) || failure.Op != "dial" {
			return response, err
		}
		g.router.Mark(engine.URL, false)
	}
	return nil, errNoEngine
}

func (g *Gateway) handleChat(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		g.fail(w, "none", http.StatusMethodNotAllowed, "invalid_request", "use POST")
		return
	}
	a, ok := g.admit(w, r)
	if !ok {
		return
	}
	response, err := g.dispatch(r.Context(), a)
	if errors.Is(err, errNoEngine) {
		g.fail(w, a.tenant, http.StatusServiceUnavailable, "overloaded", err.Error())
		return
	}
	if err != nil {
		g.abort(w, r, a, err)
		return
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		g.refuse(w, r, a, response)
		return
	}
	events := json.NewDecoder(response.Body)
	c, err := g.started(a, events)
	if err != nil {
		g.abort(w, r, a, err)
		return
	}
	w.Header().Set("X-LF-Replica", g.cfg.Replica)
	if a.request.Stream {
		g.stream(w, r, c, events)
	} else {
		g.answer(w, r, c, events)
	}
}

// refuse passes the engine's refusal on if the engine vouches that the request had no effect.
func (g *Gateway) refuse(w http.ResponseWriter, r *http.Request, a *admission, response *http.Response) {
	var refusal struct {
		Error struct {
			Message  string `json:"message"`
			Definite bool   `json:"definite"`
		} `json:"error"`
	}
	err := json.NewDecoder(io.LimitReader(response.Body, 1<<16)).Decode(&refusal)
	switch {
	case err == nil && refusal.Error.Definite && response.StatusCode == http.StatusBadRequest:
		g.fail(w, a.tenant, http.StatusBadRequest, "invalid_request", refusal.Error.Message)
	case err == nil && refusal.Error.Definite && response.StatusCode == http.StatusServiceUnavailable:
		g.fail(w, a.tenant, http.StatusServiceUnavailable, "overloaded", refusal.Error.Message)
	default:
		g.abort(w, r, a, fmt.Errorf("the engine answered %d", response.StatusCode))
	}
}

const engineFailed = "the engine did not complete the request"

// abort answers a request that failed after an engine had received it and before the client saw any result.
func (g *Gateway) abort(w http.ResponseWriter, r *http.Request, a *admission, err error) {
	if g.abandoned(r, a) {
		return
	}
	log.Printf("chat: request %s of tenant %s: %v", a.requestID, a.tenant, err)
	g.fail(w, a.tenant, http.StatusInternalServerError, "internal", engineFailed)
}

// abandoned counts a request whose client has gone.
func (g *Gateway) abandoned(r *http.Request, a *admission) bool {
	if r.Context().Err() == nil {
		return false
	}
	g.metrics.Request(a.tenant, "499")
	return true
}

func nextEvent(events *json.Decoder) (engineEvent, error) {
	var event engineEvent
	if err := events.Decode(&event); err != nil {
		return event, fmt.Errorf("engine stream: %w", err)
	}
	if event.Kind == "error" {
		return event, fmt.Errorf("engine error: %s", event.Message)
	}
	return event, nil
}

// started reads the first event, with which the engine reports what it found in its cache.
func (g *Gateway) started(a *admission, events *json.Decoder) (*completion, error) {
	start, err := nextEvent(events)
	if err != nil {
		return nil, err
	}
	if start.Kind != "start" || start.BlockTokens <= 0 || start.SharedCachedBlocks < 0 ||
		start.CachedBlocks < start.SharedCachedBlocks || start.CachedBlocks > start.PromptTokens/start.BlockTokens ||
		(start.SharedCachedBlocks > 0 && (a.version == 0 || !a.record.SharedOptIn)) {
		return nil, fmt.Errorf("invalid start event %+v", start)
	}
	return &completion{
		admission: a,
		model:     g.cfg.Model,
		created:   time.Now().Unix(),
		cached:    start.CachedBlocks * start.BlockTokens,
		shared:    start.SharedCachedBlocks * start.BlockTokens,
	}, nil
}

// follow passes the text of every token on until the engine is done, and returns its last event.
func follow(events *json.Decoder, token func(text string) error) (engineEvent, error) {
	for {
		event, err := nextEvent(events)
		if err != nil {
			return event, err
		}
		switch event.Kind {
		case "token":
			if err := token(event.Text); err != nil {
				return event, err
			}
		case "done":
			return event, nil
		default:
			return event, fmt.Errorf("unexpected engine event %q", event.Kind)
		}
	}
}

// charge makes the usage event durable. It must succeed before the client can see that its result is complete.
func (g *Gateway) charge(r *http.Request, c *completion, done engineEvent) error {
	if err := r.Context().Err(); err != nil {
		return err
	}
	event, err := json.Marshal(UsageEvent{
		EventID:            c.eventID,
		RequestID:          c.requestID,
		TenantID:           c.record.TenantID,
		PricesNano:         c.record.PricesNano,
		Model:              c.model,
		AdmittedMS:         c.at.UnixMilli(),
		PromptTokens:       done.PromptTokens,
		CompletionTokens:   done.CompletionTokens,
		CachedTokens:       c.cached - c.shared,
		SharedCachedTokens: c.shared,
		PromptRef:          c.request.PromptRef,
		PromptVersion:      c.version,
	})
	if err != nil {
		return err
	}
	return g.outbox.Add(c.eventID, event)
}

func (c *completion) usage(done engineEvent) map[string]any {
	return map[string]any{
		"prompt_tokens":         done.PromptTokens,
		"completion_tokens":     done.CompletionTokens,
		"total_tokens":          done.PromptTokens + done.CompletionTokens,
		"prompt_tokens_details": map[string]any{"cached_tokens": c.cached, "shared_cached_tokens": c.shared},
	}
}

// answer collects the whole result for one response body.
func (g *Gateway) answer(w http.ResponseWriter, r *http.Request, c *completion, events *json.Decoder) {
	var text strings.Builder
	done, err := follow(events, func(part string) error {
		text.WriteString(part)
		return nil
	})
	if err == nil {
		err = g.charge(r, c, done)
	}
	if err != nil {
		g.abort(w, r, c.admission, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"id": "chatcmpl-" + c.requestID, "object": "chat.completion", "created": c.created, "model": c.model,
		"choices": []any{map[string]any{
			"index":         0,
			"message":       map[string]any{"role": "assistant", "content": text.String()},
			"finish_reason": done.FinishReason,
		}},
		"usage": c.usage(done),
	})
	g.metrics.Request(c.tenant, "200")
}

func (c *completion) chunk(choices ...any) map[string]any {
	return map[string]any{
		"id": "chatcmpl-" + c.requestID, "object": "chat.completion.chunk", "created": c.created, "model": c.model,
		"choices": append([]any{}, choices...), // never null
	}
}

func choice(delta map[string]any, finish any) map[string]any {
	return map[string]any{"index": 0, "delta": delta, "finish_reason": finish}
}

// frame encodes one server-sent event.
func frame(value any) string {
	data, _ := json.Marshal(value) // maps of strings and numbers always encode
	return "data: " + string(data) + "\n\n"
}

// stream passes every token on as soon as the engine reports it.
func (g *Gateway) stream(w http.ResponseWriter, r *http.Request, c *completion, events *json.Decoder) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	controller := http.NewResponseController(w)
	send := func(frames string) error {
		if _, err := io.WriteString(w, frames); err != nil {
			return err
		}
		return controller.Flush()
	}
	err := send(frame(c.chunk(choice(map[string]any{"role": "assistant"}, nil))))
	var done engineEvent
	if err == nil {
		done, err = follow(events, func(text string) error {
			return send(frame(c.chunk(choice(map[string]any{"content": text}, nil))))
		})
	}
	if err == nil {
		err = g.charge(r, c, done)
	}
	if err != nil {
		if !g.abandoned(r, c.admission) {
			log.Printf("chat: request %s of tenant %s: %v", c.requestID, c.tenant, err)
			_ = send(frame(errorBody(http.StatusInternalServerError, "internal", engineFailed)))
			g.metrics.Request(c.tenant, "500")
		}
		return
	}
	last := frame(c.chunk(choice(map[string]any{}, done.FinishReason)))
	if c.request.IncludeUsage {
		usage := c.chunk()
		usage["usage"] = c.usage(done)
		last += frame(usage)
	}
	_ = send(last + "data: [DONE]\n\n")
	g.metrics.Request(c.tenant, "200")
}
