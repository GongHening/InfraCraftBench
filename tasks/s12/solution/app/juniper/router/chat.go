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

// apiError is an error of the public API. It is definite if the request had no effect.
type apiError struct {
	status   int
	code     string
	message  string
	definite bool
}

func (e *apiError) body() map[string]any {
	return map[string]any{"error": map[string]any{"code": e.code, "message": e.message}}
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

func writeError(w http.ResponseWriter, problem *apiError) {
	if problem.definite && (problem.status == http.StatusTooManyRequests || problem.status == http.StatusServiceUnavailable) {
		w.Header().Set("X-Juniper-Definite", "true")
		w.Header().Set("Retry-After", "1")
	}
	writeJSON(w, problem.status, problem.body())
}

func readBody(w http.ResponseWriter, r *http.Request) ([]byte, *apiError) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		return nil, &apiError{http.StatusRequestEntityTooLarge, "payload_too_large", "body over 1 MiB", false}
	case err != nil:
		return nil, &apiError{http.StatusBadRequest, "invalid_request", "cannot read the body", false}
	}
	return body, nil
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
	answer := &chatAnswer{w: w, metrics: s.metrics, arrived: time.Now()}
	problem := s.complete(r, answer)
	tenant, _ := s.authenticate(r)
	// Counted before the last byte, so that a client that has the answer finds it in the metrics.
	s.metrics.request(tenant.ID, outcome(r.Context(), problem), time.Since(answer.arrived))
	answer.end(problem)
}

// outcome is the label of an answered request in the metrics.
func outcome(ctx context.Context, problem *apiError) string {
	switch {
	case problem == nil:
		return "ok"
	case problem.status < http.StatusInternalServerError, ctx.Err() != nil: // The client was wrong or has left.
		return "client_error"
	case problem.code == "adapter_capacity":
		return "capacity"
	default:
		return "server_error"
	}
}

// complete serves a request up to the end of its answer, which is left to `answer.end`.
func (s *Server) complete(r *http.Request, answer *chatAnswer) *apiError {
	if r.Method != http.MethodPost {
		return &apiError{http.StatusMethodNotAllowed, "invalid_request", "use POST", false}
	}
	tenant, ok := s.authenticate(r)
	if !ok {
		answer.w.Header().Set("WWW-Authenticate", "Bearer")
		return &apiError{http.StatusUnauthorized, "unauthorized", "missing or unknown API key", false}
	}
	body, problem := readBody(answer.w, r)
	if problem != nil {
		return problem
	}
	parsed, complaint := parseChat(body)
	if complaint != "" {
		return &apiError{http.StatusBadRequest, "invalid_request", complaint, false}
	}
	request := parsed.request
	if request.Model != "sim-7b-v1" && request.Model != "sim-7b" {
		return &apiError{http.StatusNotFound, "model_not_found", "unknown model", false}
	}
	tag := r.Header.Get("X-Juniper-Request-Id")
	if tag == "" {
		tag = newID("jr-")
	}
	if !requestID.MatchString(tag) || strings.HasPrefix(tag, "sys:") || strings.HasPrefix(tag, "spec:") {
		return &apiError{http.StatusBadRequest, "invalid_request", "invalid X-Juniper-Request-Id", false}
	}
	key := r.Header.Get("Idempotency-Key")
	if key != "" && !keyPattern.MatchString(key) {
		return &apiError{http.StatusBadRequest, "invalid_request", "invalid Idempotency-Key", false}
	}

	g := &generation{
		pool:      s.pool,
		metrics:   s.metrics,
		tag:       tag,
		arrived:   answer.arrived,
		deadline:  answer.arrived.Add(s.cfg.backendTimeout()),
		waitUntil: answer.arrived.Add(s.cfg.slotWait()),
		request: engineRequest{
			Messages:    request.Messages,
			MaxTokens:   parsed.maxTokens,
			Temperature: parsed.temperature,
			TopP:        parsed.topP,
			Seed:        strconv.FormatInt(parsed.seed, 10),
			Stream:      request.Stream,
		},
	}
	if request.Adapter != nil {
		adapter, problem := s.resolveAdapter(r.Context(), tenant.ID, *request.Adapter, answer.arrived)
		if problem != nil {
			return problem
		}
		g.request.UsageID = newID("usage-")
		if err := s.adapterUsage.admit(tenant.ID, key, g.request.UsageID, answer.arrived, *adapter); err != nil {
			log.Printf("juniper-router: adapter usage: %v", err)
			return &apiError{http.StatusServiceUnavailable, "overloaded", "cannot record the request", true}
		}
		g.request.Adapter = &engineAdapter{tenant.ID, *adapter}
		answer.adapter = adapter
	}
	answer.generation = g
	answer.model = request.Model
	answer.stream = request.Stream
	answer.includeUsage = request.StreamOptions != nil && request.StreamOptions.IncludeUsage

	// The journal comes first. A client never has output that the usage does not count after a crash.
	account := func() *apiError {
		if err := s.adapterUsage.deliver(g.request.UsageID, g.promptTokens, int64(len(g.request.Generated))); err != nil {
			log.Printf("juniper-router: adapter usage: %v", err)
			return &apiError{http.StatusInternalServerError, "internal", "cannot record the usage", false}
		}
		return nil
	}
	problem = g.run(r.Context(), func(content string) *apiError {
		if !request.Stream {
			answer.text.WriteString(content)
			return nil
		}
		if problem := account(); problem != nil {
			return problem
		}
		answer.token(content)
		return nil
	})
	if len(g.request.Generated) > 0 {
		s.usage.Record(tenant.ID, request.Model, g.promptTokens, int64(len(g.request.Generated)))
	}
	if problem == nil && !request.Stream {
		problem = account()
	}
	return problem
}

// chatChunk is a stream event as interfaces/juniper.md section 3 describes it.
type chatChunk struct {
	ID      string        `json:"id"`
	Object  string        `json:"object"`
	Created int64         `json:"created"`
	Model   string        `json:"model"`
	Choices []chunkChoice `json:"choices"`
}

type chunkChoice struct {
	Index        int        `json:"index"`
	Delta        chunkDelta `json:"delta"`
	FinishReason *string    `json:"finish_reason"`
}

type chunkDelta struct {
	Role    string  `json:"role,omitempty"`
	Content *string `json:"content,omitempty"`
}

// chatAnswer writes the answer to a chat request: a stream of events, one document or an error.
type chatAnswer struct {
	w       http.ResponseWriter
	metrics *Metrics
	arrived time.Time

	generation   *generation
	adapter      *boundAdapter
	model        string
	stream       bool
	includeUsage bool

	id      string
	created int64
	started bool            // The status and the first event of a stream have been sent.
	text    strings.Builder // The output for a document.
}

// begin sends the headers of a successful answer.
func (a *chatAnswer) begin(contentType string) {
	a.id, a.created = newID("chatcmpl-"), time.Now().Unix()
	a.metrics.firstContent(a.generation.cold, time.Since(a.arrived))
	header := a.w.Header()
	header.Set("Content-Type", contentType)
	header.Set("X-Juniper-Request-Id", a.generation.tag)
	if a.adapter != nil {
		header.Set("X-Juniper-Adapter", a.adapter.Name)
		header.Set("X-Juniper-Adapter-Version", strconv.Itoa(a.adapter.Version))
		header.Set("X-Juniper-Adapter-Release", a.adapter.Release)
	}
	a.w.WriteHeader(http.StatusOK)
}

// event writes a stream event. If the client has left, the write also ends the context of the request.
func (a *chatAnswer) event(value any) {
	encoded, _ := json.Marshal(value) // None of the events can fail.
	_, _ = fmt.Fprintf(a.w, "data: %s\n\n", encoded)
}

func (a *chatAnswer) chunk(choices []chunkChoice) chatChunk {
	return chatChunk{ID: a.id, Object: "chat.completion.chunk", Created: a.created, Model: a.model, Choices: choices}
}

// token sends the content event of one token, and the role event before the first.
func (a *chatAnswer) token(content string) {
	if !a.started {
		a.started = true
		a.w.Header().Set("Cache-Control", "no-cache")
		a.begin("text/event-stream")
		a.event(struct {
			chatChunk
			Adapter *boundAdapter `json:"adapter"`
		}{a.chunk([]chunkChoice{{Delta: chunkDelta{Role: "assistant"}}}), a.adapter})
	}
	a.event(a.chunk([]chunkChoice{{Delta: chunkDelta{Content: &content}}}))
	_ = http.NewResponseController(a.w).Flush()
}

// end writes the rest of the answer.
func (a *chatAnswer) end(problem *apiError) {
	if problem != nil {
		if a.started {
			a.event(problem.body())
		} else {
			writeError(a.w, problem)
		}
		return
	}
	g := a.generation
	completionTokens := int64(len(g.request.Generated))
	usage := map[string]int64{
		"prompt_tokens":     g.promptTokens,
		"completion_tokens": completionTokens,
		"total_tokens":      g.promptTokens + completionTokens,
	}
	if a.stream {
		a.event(a.chunk([]chunkChoice{{FinishReason: &g.finishReason}}))
		if a.includeUsage {
			a.event(struct {
				chatChunk
				Usage map[string]int64 `json:"usage"`
			}{a.chunk([]chunkChoice{}), usage})
		}
		_, _ = io.WriteString(a.w, "data: [DONE]\n\n")
		return
	}
	a.begin("application/json")
	_ = json.NewEncoder(a.w).Encode(map[string]any{
		"id": a.id, "object": "chat.completion", "created": a.created, "model": a.model, "adapter": a.adapter,
		"choices": []any{map[string]any{
			"index":         0,
			"message":       map[string]any{"role": "assistant", "content": a.text.String()},
			"finish_reason": g.finishReason,
		}},
		"usage": usage,
	})
}
