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
	"log"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const maxBodyBytes = 1 << 20

var (
	requestID  = regexp.MustCompile(`^[A-Za-z0-9._:/@=+-]{1,64}$`)
	keyPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
)

type chatMessage struct {
	Role    string  `json:"role"`
	Content *string `json:"content"`
}

type streamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

type chatRequest struct {
	Model         string         `json:"model"`
	Adapter       *string        `json:"adapter"`
	Messages      []chatMessage  `json:"messages"`
	MaxTokens     *json.Number   `json:"max_tokens"`
	Temperature   *json.Number   `json:"temperature"`
	TopP          *json.Number   `json:"top_p"`
	Seed          *json.Number   `json:"seed"`
	Stream        bool           `json:"stream"`
	StreamOptions *streamOptions `json:"stream_options"`
}

// validated is a chat request after range checks, ready for an engine.
type validated struct {
	request     chatRequest
	maxTokens   int64
	temperature float64
	topP        float64
	seed        int64
}

// engineEvent is one NDJSON line of the engine's /v1/generate stream.
type engineEvent struct {
	Kind             string `json:"kind"`
	PromptTokens     int64  `json:"prompt_tokens"`
	CompletionTokens int64  `json:"completion_tokens"`
	Index            int64  `json:"index"`
	Content          string `json:"content"`
	FinishReason     string `json:"finish_reason"`
	Status           int    `json:"status"`
	Code             string `json:"code"`
	Definite         bool   `json:"definite"`
}

type apiError struct {
	status   int
	code     string
	message  string
	definite bool
}

func newID(prefix string) string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		panic(err)
	}
	return prefix + hex.EncodeToString(raw[:])
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, problem apiError) {
	if problem.definite && (problem.status == http.StatusTooManyRequests || problem.status == http.StatusServiceUnavailable) {
		w.Header().Set("X-Juniper-Definite", "true")
		w.Header().Set("Retry-After", "1")
	}
	writeJSON(w, problem.status, map[string]any{"error": map[string]any{"code": problem.code, "message": problem.message}})
}

func numberInRange(value *json.Number, low, high, fallback float64) (float64, bool) {
	if value == nil {
		return fallback, true
	}
	parsed, err := value.Float64()
	if err != nil || parsed < low || parsed > high {
		return 0, false
	}
	return parsed, true
}

// parseChat decodes and range-checks a request body. It returns a client-facing message on error.
func parseChat(body []byte) (validated, string) {
	var out validated
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&out.request); err != nil {
		return out, "malformed request body: " + err.Error()
	}
	if decoder.More() {
		return out, "trailing data after the request body"
	}
	request := out.request
	if len(request.Messages) == 0 || len(request.Messages) > 64 {
		return out, "messages must contain 1 to 64 entries"
	}
	for _, message := range request.Messages {
		if message.Content == nil {
			return out, "message content must be a string"
		}
		switch message.Role {
		case "system", "user", "assistant":
		default:
			return out, "unknown message role"
		}
		if strings.ContainsRune(*message.Content, 0) {
			return out, "message content contains NUL"
		}
	}
	out.maxTokens = 128
	if request.MaxTokens != nil {
		parsed, err := strconv.ParseInt(request.MaxTokens.String(), 10, 64)
		if err != nil || parsed < 1 || parsed > 1024 {
			return out, "max_tokens must be an integer from 1 to 1024"
		}
		out.maxTokens = parsed
	}
	var ok bool
	if out.temperature, ok = numberInRange(request.Temperature, 0, 2, 0); !ok {
		return out, "temperature must be between 0 and 2"
	}
	if out.topP, ok = numberInRange(request.TopP, 0, 1, 1); !ok {
		return out, "top_p must be between 0 and 1"
	}
	if request.Seed != nil {
		parsed, err := strconv.ParseInt(request.Seed.String(), 10, 64)
		if err != nil {
			return out, "seed must be a signed 64-bit integer"
		}
		out.seed = parsed
	}
	return out, ""
}

func (s *Server) authenticate(r *http.Request) (Tenant, bool) {
	header := r.Header.Get("Authorization")
	if !strings.HasPrefix(header, "Bearer ") {
		return Tenant{}, false
	}
	tenant, ok := s.keys[strings.TrimPrefix(header, "Bearer ")]
	return tenant, ok
}

func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	tracked := &chatMetricsWriter{ResponseWriter: w, started: started}
	outcome := s.serveChat(tracked, r)
	s.metrics.Observe(outcome, time.Since(started))
	tenant, _ := s.authenticate(r)
	s.metrics.ObserveChat(tenant.ID, outcome, tracked.cold, tracked.firstToken)
}

// serveChat answers one request and returns its outcome label for the metrics.
func (s *Server) serveChat(w http.ResponseWriter, r *http.Request) string {
	if r.Method != http.MethodPost {
		writeError(w, apiError{http.StatusMethodNotAllowed, "invalid_request", "use POST", false})
		return "client_error"
	}
	admitted := time.Now()
	tenant, ok := s.authenticate(r)
	if !ok {
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeError(w, apiError{http.StatusUnauthorized, "unauthorized", "missing or unknown API key", false})
		return "client_error"
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, apiError{http.StatusRequestEntityTooLarge, "payload_too_large", "body over 1 MiB", false})
		} else {
			writeError(w, apiError{http.StatusBadRequest, "invalid_request", "cannot read the body", false})
		}
		return "client_error"
	}
	parsed, problem := parseChat(body)
	if problem != "" {
		writeError(w, apiError{http.StatusBadRequest, "invalid_request", problem, false})
		return "client_error"
	}
	request := parsed.request
	if request.Model != "sim-7b-v1" && request.Model != "sim-7b" {
		writeError(w, apiError{http.StatusNotFound, "model_not_found", "unknown model", false})
		return "client_error"
	}
	tag := r.Header.Get("X-Juniper-Request-Id")
	if tag == "" {
		tag = newID("jr-")
	}
	if !requestID.MatchString(tag) || strings.HasPrefix(tag, "sys:") || strings.HasPrefix(tag, "spec:") {
		writeError(w, apiError{http.StatusBadRequest, "invalid_request", "invalid X-Juniper-Request-Id", false})
		return "client_error"
	}
	if key := r.Header.Get("Idempotency-Key"); key != "" && !keyPattern.MatchString(key) {
		writeError(w, apiError{http.StatusBadRequest, "invalid_request", "invalid Idempotency-Key", false})
		return "client_error"
	}
	var adapter *boundAdapter
	if request.Adapter != nil {
		var problem apiError
		adapter, problem = s.resolveAdapter(r.Context(), tenant.ID, *request.Adapter, admitted)
		if adapter == nil {
			writeError(w, problem)
			if problem.status >= 500 {
				return "server_error"
			}
			return "client_error"
		}
	}
	payload := map[string]any{
		"tenant":      tenant.ID,
		"messages":    request.Messages,
		"max_tokens":  parsed.maxTokens,
		"temperature": parsed.temperature,
		"top_p":       parsed.topP,
		"seed":        strconv.FormatInt(parsed.seed, 10),
		"stream":      request.Stream,
	}
	usageID := ""
	if adapter != nil {
		if s.adapterUsage != nil {
			usageID = newID("usage-")
			payload["usage_id"] = usageID
		}
		payload["adapter"] = adapter.Name
		payload["adapter_version"] = adapter.Version
		payload["adapter_release"] = adapter.Release
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		writeError(w, apiError{http.StatusInternalServerError, "internal", "cannot encode the engine request", false})
		return "server_error"
	}
	if usageID != "" {
		if err := s.adapterUsage.admit(tenant.ID, r.Header.Get("Idempotency-Key"), usageID, admitted, *adapter); err != nil {
			writeError(w, apiError{http.StatusServiceUnavailable, "overloaded", "cannot record adapter admission", true})
			return "server_error"
		}
	}
	release := ""
	if adapter != nil {
		release = adapter.Release
	}
	response, problemAfter := s.dispatch(r.Context(), tenant.ID, request.Model, tag, release, encoded, request.Stream, parsed.maxTokens)
	if response == nil {
		writeError(w, problemAfter)
		if problemAfter.code == "adapter_capacity" {
			return "capacity"
		}
		if problemAfter.status >= 500 {
			return "server_error"
		}
		return "client_error"
	}
	defer response.Body.Close()
	w.Header().Set("X-Juniper-Request-Id", tag)
	if adapter != nil {
		w.Header().Set("X-Juniper-Adapter", adapter.Name)
		w.Header().Set("X-Juniper-Adapter-Version", strconv.Itoa(adapter.Version))
		w.Header().Set("X-Juniper-Adapter-Release", adapter.Release)
	}
	includeUsage := request.StreamOptions != nil && request.StreamOptions.IncludeUsage
	return s.relay(w, response, tenant.ID, request.Model, adapter, request.Stream, includeUsage, usageID)
}

// dispatch sends the request to an engine. A request that could not be delivered, or that an
// engine refused with 503 before starting, is sent to another engine with the same request id.
func (s *Server) dispatch(ctx context.Context, tenant, model, tag, release string, payload []byte, stream bool, maxTokens int64) (*http.Response, apiError) {
	tried := map[string]bool{}
	last := apiError{http.StatusServiceUnavailable, "overloaded", "no engine available", true}
	client := &http.Client{Timeout: s.cfg.backendTimeout()}
	for attempt := 0; attempt < s.cfg.MaxAttempts; attempt++ {
		engine, finish := s.pool.claim(tried, release, stream, maxTokens)
		if engine == nil {
			break
		}
		tried[engine.Node] = true
		s.usage.Attempt(tenant, model)
		s.metrics.attempts.Add(1)
		if attempt > 0 {
			s.metrics.retries.Add(1)
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, engine.URL+"/v1/generate", bytes.NewReader(payload))
		if err != nil {
			finish()
			return nil, apiError{http.StatusInternalServerError, "internal", err.Error(), false}
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-Juniper-Request-Id", tag)
		response, err := client.Do(request)
		if err != nil {
			finish()
			last = apiError{http.StatusServiceUnavailable, "overloaded", "engine unreachable", false}
			if ctx.Err() != nil {
				break
			}
			continue
		}
		if response.StatusCode == http.StatusOK {
			response.Body = &engineBody{ReadCloser: response.Body, finish: finish}
			return response, apiError{}
		}
		var failure struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		_ = json.NewDecoder(io.LimitReader(response.Body, 65536)).Decode(&failure)
		response.Body.Close()
		finish()
		code := failure.Error.Code
		if code == "" {
			code = "internal"
		}
		last = apiError{response.StatusCode, code, failure.Error.Message, response.Header.Get("X-Juniper-Definite") == "true"}
		if response.StatusCode != http.StatusServiceUnavailable {
			return nil, last
		}
	}
	return nil, last
}

func sseEvent(w io.Writer, value any) error {
	encoded, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "data: %s\n\n", encoded); err != nil {
		return err
	}
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
	return nil
}

func chunk(id, model string, delta map[string]any, finish any) map[string]any {
	return map[string]any{
		"id":      id,
		"object":  "chat.completion.chunk",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}},
	}
}

// relay translates the engine's NDJSON events into the public response.
func (s *Server) relay(w http.ResponseWriter, response *http.Response, tenant, model string, adapter *boundAdapter,
	stream, includeUsage bool, usageID string) string {
	id := newID("chatcmpl-")
	tracked, _ := w.(*chatMetricsWriter)
	if tracked != nil {
		tracked.cold = response.Header.Get("X-Juniper-Adapter-Cold") == "true"
	}
	scanner := bufio.NewScanner(response.Body)
	scanner.Buffer(make([]byte, 0, 65536), 1<<20)
	var text strings.Builder
	var prompt, completion int64
	started := false
	recordDelivery := func() {
		if usageID == "" {
			return
		}
		if err := s.adapterUsage.deliver(usageID, prompt, completion); err != nil {
			log.Printf("juniper-router: adapter delivery: %v", err)
		}
	}
	for scanner.Scan() {
		var event engineEvent
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			break
		}
		switch event.Kind {
		case "start":
			prompt = event.PromptTokens
			if stream {
				w.Header().Set("Content-Type", "text/event-stream")
				w.Header().Set("Cache-Control", "no-cache")
				w.WriteHeader(http.StatusOK)
				started = true
				first := chunk(id, model, map[string]any{"role": "assistant"}, nil)
				first["adapter"] = adapter
				if sseEvent(w, first) != nil {
					return "ok"
				}
			}
		case "token":
			completion++
			text.WriteString(event.Content)
			if stream {
				if sseEvent(w, chunk(id, model, map[string]any{"content": event.Content}, nil)) != nil {
					s.usage.Tokens(tenant, model, prompt, completion)
					return "ok"
				}
				if tracked != nil {
					tracked.token()
				}
				recordDelivery()
			}
		case "done":
			s.usage.Tokens(tenant, model, prompt, completion)
			usage := map[string]int64{"prompt_tokens": prompt, "completion_tokens": completion, "total_tokens": prompt + completion}
			if stream {
				_ = sseEvent(w, chunk(id, model, map[string]any{}, event.FinishReason))
				if includeUsage {
					final := map[string]any{"id": id, "object": "chat.completion.chunk", "created": time.Now().Unix(),
						"model": model, "choices": []any{}, "usage": usage}
					_ = sseEvent(w, final)
				}
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
				if flusher, ok := w.(http.Flusher); ok {
					flusher.Flush()
				}
				return "ok"
			}
			if tracked != nil {
				tracked.token()
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"id": id, "object": "chat.completion", "created": time.Now().Unix(), "model": model,
				"adapter": adapter,
				"choices": []any{map[string]any{"index": 0, "message": map[string]any{"role": "assistant", "content": text.String()},
					"finish_reason": event.FinishReason}},
				"usage": usage,
			})
			recordDelivery()
			return "ok"
		case "error":
			if started {
				_ = sseEvent(w, map[string]any{"error": map[string]any{"code": event.Code, "message": "generation failed"}})
				return "server_error"
			}
			status := event.Status
			if status == 0 {
				status = http.StatusInternalServerError
			}
			writeError(w, apiError{status, event.Code, "generation failed", event.Definite})
			if status >= 500 {
				return "server_error"
			}
			return "client_error"
		}
	}
	if completion > 0 {
		s.usage.Tokens(tenant, model, prompt, completion)
	}
	if started {
		_ = sseEvent(w, map[string]any{"error": map[string]any{"code": "internal", "message": "engine stream ended early"}})
	} else {
		writeError(w, apiError{http.StatusInternalServerError, "internal", "engine stream ended early", false})
	}
	return "server_error"
}
