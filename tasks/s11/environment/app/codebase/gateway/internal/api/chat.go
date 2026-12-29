// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"fennel/gateway/internal/billing"
	"fennel/gateway/internal/engine"
	"fennel/gateway/internal/route"
)

type chatRequest struct {
	requestID    string
	tenant       string
	engineReq    engine.Request
	stream       bool
	includeUsage bool
	promptBytes  int
	affinity     uint64
}

func rawNumber(raw json.RawMessage) (json.Number, bool) {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || !(t[0] == '-' || (t[0] >= '0' && t[0] <= '9')) {
		return "", false
	}
	var n json.Number
	if err := json.Unmarshal(t, &n); err != nil {
		return "", false
	}
	return n, true
}

func isNull(raw json.RawMessage) bool {
	return string(bytes.TrimSpace(raw)) == "null"
}

// parseChat validates a body against fennel-api.md Section 3 and builds the engine request.
func (s *Server) parseChat(body []byte) (*chatRequest, *apiError) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var fields map[string]json.RawMessage
	if err := dec.Decode(&fields); err != nil || fields == nil {
		return nil, invalid("invalid_json", "body must be a JSON object")
	}
	if rest, _ := io.ReadAll(dec.Buffered()); len(bytes.TrimSpace(rest)) > 0 || dec.More() {
		return nil, invalid("invalid_json", "trailing data after the JSON object")
	}
	cr := &chatRequest{}
	req := engine.Request{MaxTokens: 256, Temperature: 1.0, TopP: 1.0}

	var model string
	if err := json.Unmarshal(fields["model"], &model); err != nil || model == "" {
		return nil, invalid("invalid_parameter", "model must be a string")
	}
	if model != s.cfg.Release && model != s.cfg.Alias {
		return nil, &apiError{status: http.StatusNotFound, typ: "not_found_error", code: "model_not_found", message: "unknown model " + model}
	}
	req.Model = s.cfg.Release

	var messages []map[string]json.RawMessage
	if err := json.Unmarshal(fields["messages"], &messages); err != nil || len(messages) == 0 || len(messages) > 256 {
		return nil, invalid("invalid_messages", "messages must be 1 to 256 objects")
	}
	for _, m := range messages {
		var role, content string
		if json.Unmarshal(m["role"], &role) != nil || json.Unmarshal(m["content"], &content) != nil {
			return nil, invalid("invalid_messages", "role and content must be strings")
		}
		if role != "system" && role != "user" && role != "assistant" {
			return nil, invalid("invalid_messages", "unknown role "+role)
		}
		req.Messages = append(req.Messages, engine.Message{Role: role, Content: content})
		cr.promptBytes += len(content)
	}

	if raw, ok := fields["max_tokens"]; ok && !isNull(raw) {
		n, ok := rawNumber(raw)
		v, err := n.Int64()
		if !ok || err != nil || v < 1 || v > 4096 {
			return nil, invalid("invalid_parameter", "max_tokens must be an integer from 1 to 4096")
		}
		req.MaxTokens = int(v)
	}
	if raw, ok := fields["temperature"]; ok && !isNull(raw) {
		n, ok := rawNumber(raw)
		v, err := n.Float64()
		if !ok || err != nil || v < 0 || v > 2 {
			return nil, invalid("invalid_parameter", "temperature must be between 0 and 2")
		}
		req.Temperature = v
	}
	if raw, ok := fields["top_p"]; ok && !isNull(raw) {
		n, ok := rawNumber(raw)
		v, err := n.Float64()
		if !ok || err != nil || v <= 0 || v > 1 {
			return nil, invalid("invalid_parameter", "top_p must be in (0, 1]")
		}
		req.TopP = v
	}
	if raw, ok := fields["seed"]; ok && !isNull(raw) {
		n, ok := rawNumber(raw)
		if !ok {
			return nil, invalid("invalid_parameter", "seed must be an integer")
		}
		if _, err := strconv.ParseInt(n.String(), 10, 64); err != nil {
			return nil, invalid("invalid_parameter", "seed must be a signed 64-bit integer")
		}
		seed := n.String()
		req.Seed = &seed
	}
	if raw, ok := fields["stop"]; ok && !isNull(raw) {
		var one string
		var many []string
		if json.Unmarshal(raw, &one) == nil {
			many = []string{one}
		} else if json.Unmarshal(raw, &many) != nil {
			return nil, invalid("invalid_parameter", "stop must be a string or an array of strings")
		}
		if len(many) > 4 {
			return nil, invalid("invalid_parameter", "at most 4 stop strings")
		}
		for _, st := range many {
			if len(st) < 1 || len(st) > 32 || !utf8.ValidString(st) {
				return nil, invalid("invalid_parameter", "stop strings have 1 to 32 bytes")
			}
		}
		req.Stop = many
	}
	if raw, ok := fields["stream"]; ok && !isNull(raw) {
		if json.Unmarshal(raw, &cr.stream) != nil {
			return nil, invalid("invalid_parameter", "stream must be a boolean")
		}
	}
	if raw, ok := fields["stream_options"]; ok && !isNull(raw) {
		var opts struct {
			IncludeUsage bool `json:"include_usage"`
		}
		if json.Unmarshal(raw, &opts) != nil {
			return nil, invalid("invalid_parameter", "stream_options must be an object")
		}
		cr.includeUsage = opts.IncludeUsage
	}
	cr.engineReq = req
	var prompt strings.Builder
	for _, m := range req.Messages {
		prompt.WriteString(m.Content)
	}
	cr.affinity = route.AffinityKey(prompt.String())
	return cr, nil
}

func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	status := http.StatusOK
	defer func() { s.metrics.CountRequest("/v1/chat/completions", status) }()
	fail := func(e *apiError) {
		status = e.status
		writeError(w, e)
	}
	if r.Method != http.MethodPost {
		fail(&apiError{status: http.StatusMethodNotAllowed, typ: "invalid_request_error", code: "method_not_allowed", message: "use POST"})
		return
	}
	tenant, ok := s.authenticate(r)
	if !ok {
		fail(&apiError{status: http.StatusUnauthorized, typ: "authentication_error", code: "invalid_api_key", message: "invalid API key"})
		return
	}
	requestID := r.Header.Get("X-Fennel-Request-Id")
	if requestID == "" {
		requestID = newRequestID()
	} else if !requestIDPattern.MatchString(requestID) || strings.HasPrefix(requestID, "sys:") || strings.HasPrefix(requestID, "spec:") {
		fail(invalid("invalid_request_id", "X-Fennel-Request-Id has an invalid form"))
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, s.cfg.MaxBodyBytes+1))
	if err != nil {
		fail(invalid("invalid_json", "cannot read body"))
		return
	}
	if int64(len(body)) > s.cfg.MaxBodyBytes {
		fail(&apiError{status: http.StatusRequestEntityTooLarge, typ: "invalid_request_error", code: "payload_too_large", message: "body above 4 MiB"})
		return
	}
	cr, perr := s.parseChat(body)
	if perr != nil {
		fail(perr)
		return
	}
	if !s.claim(requestID) {
		fail(&apiError{status: http.StatusConflict, typ: "conflict_error", code: "request_in_progress", message: "a request with this id is in flight", definite: true, retryAfter: 1})
		return
	}
	defer s.unclaim(requestID)
	cr.requestID = requestID
	cr.tenant = tenant
	cr.engineReq.RequestID = requestID
	s.metrics.Inflight(1)
	defer s.metrics.Inflight(-1)
	status = s.relay(w, r, cr)
}

// leg is one engine stream that served (part of) a request.
type leg struct {
	node    string
	address string
	stream  *engine.Stream
}

// accounting collects the usage that the engine legs of a request reported.
type accounting struct {
	admitted time.Time
	usage    []engine.Event
}

func (s *Server) dispatch(r *http.Request, cr *chatRequest, exclude map[string]bool) (*leg, *apiError) {
	for attempt := 0; attempt < 2; attempt++ {
		rep, ok := s.router.Pick(exclude, cr.affinity, cr.promptBytes)
		if !ok {
			break
		}
		s.router.Acquire(rep.Node)
		st, err := s.engines.Dispatch(r.Context(), rep.Address, cr.engineReq, s.cfg.DispatchTimeout)
		if err == nil {
			return &leg{node: rep.Node, address: rep.Address, stream: st}, nil
		}
		s.router.Release(rep.Node)
		var de *engine.DispatchError
		if errors.As(err, &de) && !de.Retryable() {
			if de.Status == http.StatusBadRequest {
				switch de.Code {
				case "context_length_exceeded", "invalid_messages":
					return nil, invalid(de.Code, "rejected by the engine")
				default:
					return nil, invalid("invalid_parameter", "rejected by the engine")
				}
			}
			if de.Status == http.StatusConflict {
				return nil, &apiError{status: http.StatusConflict, typ: "conflict_error", code: "request_in_progress", message: "request id in flight", definite: true, retryAfter: 1}
			}
			return nil, &apiError{status: http.StatusInternalServerError, typ: "internal_error", code: "internal", message: err.Error()}
		}
		log.Printf("relay %s: %s on %s, trying another replica", cr.requestID, err, rep.Node)
		exclude[rep.Node] = true
	}
	return nil, &apiError{status: http.StatusServiceUnavailable, typ: "service_unavailable_error", code: "overloaded", message: "no engine can take the request", definite: true, retryAfter: 1}
}

func (s *Server) relay(w http.ResponseWriter, r *http.Request, cr *chatRequest) int {
	acc := &accounting{admitted: time.Now()}
	exclude := map[string]bool{}
	current, aerr := s.dispatch(r, cr, exclude)
	if aerr != nil {
		writeError(w, aerr)
		return aerr.status
	}
	release := func(l *leg) {
		l.stream.Close()
		s.router.Release(l.node)
	}
	if cr.stream {
		s.relayStream(w, r, cr, acc, current, exclude, release)
	} else {
		s.relayJSON(w, r, cr, acc, current, exclude, release)
	}
	return http.StatusOK
}

func (s *Server) bill(cr *chatRequest, acc *accounting, outcome string, prompt, completion int) {
	if len(acc.usage) > 0 && outcome == "completed" {
		for _, ev := range acc.usage {
			s.usage.Record(billing.Record{RequestID: cr.requestID, Tenant: cr.tenant, Model: s.cfg.Release,
				AdmittedMs: acc.admitted.UnixMilli(), PromptTokens: ev.PromptTokens, CompletionTokens: ev.CompletionTokens, Outcome: outcome})
		}
		return
	}
	s.usage.Record(billing.Record{RequestID: cr.requestID, Tenant: cr.tenant, Model: s.cfg.Release,
		AdmittedMs: acc.admitted.UnixMilli(), PromptTokens: prompt, CompletionTokens: completion, Outcome: outcome})
}

func (s *Server) relayStream(w http.ResponseWriter, r *http.Request, cr *chatRequest, acc *accounting, current *leg,
	exclude map[string]bool, release func(*leg)) {
	flusher, _ := w.(http.Flusher)
	sse := newSSE(w, flusher, cr.requestID, s.cfg.Release)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Fennel-Request-Id", cr.requestID)
	w.WriteHeader(http.StatusOK)
	if err := sse.role(); err != nil {
		release(current)
		s.bill(cr, acc, "cancelled", current.stream.First.PromptTokens, 0)
		return
	}
	prompt := current.stream.First.PromptTokens
	written := 0
	started := time.Now()
	for {
		ev, err := current.stream.Next()
		if err != nil {
			release(current)
			if written == 0 && !exclude[current.node] {
				exclude[current.node] = true
				next, aerr := s.dispatch(r, cr, exclude)
				if aerr == nil {
					current = next
					continue
				}
			}
			_ = sse.fail("stream_interrupted", "engine stream ended early")
			s.bill(cr, acc, "failed", prompt, written)
			return
		}
		switch ev.Kind {
		case "token":
			if written == 0 {
				s.metrics.ObserveTTFT(time.Since(started))
			}
			if err := sse.content(ev.Text); err != nil {
				release(current)
				s.bill(cr, acc, "cancelled", prompt, written)
				return
			}
			written++
		case "done":
			acc.usage = append(acc.usage, ev)
			_ = sse.finish(ev.FinishReason)
			if cr.includeUsage {
				_ = sse.usage(ev.PromptTokens, ev.CompletionTokens)
			}
			_ = sse.done()
			release(current)
			s.bill(cr, acc, "completed", ev.PromptTokens, ev.CompletionTokens)
			return
		case "error":
			release(current)
			if written == 0 && ev.Definite {
				exclude[current.node] = true
				next, aerr := s.dispatch(r, cr, exclude)
				if aerr == nil {
					current = next
					continue
				}
			}
			_ = sse.fail("stream_interrupted", ev.Code)
			s.bill(cr, acc, "failed", prompt, written)
			return
		default:
			// Unknown event kinds (for example the pilot's "handoff") are not part of the client stream.
		}
	}
}

func (s *Server) relayJSON(w http.ResponseWriter, r *http.Request, cr *chatRequest, acc *accounting, current *leg,
	exclude map[string]bool, release func(*leg)) {
	var text strings.Builder
	count := 0
	for {
		ev, err := current.stream.Next()
		if err == nil && ev.Kind == "token" {
			text.WriteString(ev.Text)
			count++
			continue
		}
		if err == nil && ev.Kind == "done" {
			acc.usage = append(acc.usage, ev)
			release(current)
			body, _ := json.Marshal(map[string]any{
				"id": "chatcmpl-" + cr.requestID, "object": "chat.completion", "created": time.Now().Unix(), "model": s.cfg.Release,
				"choices": []any{map[string]any{"index": 0, "message": map[string]string{"role": "assistant", "content": text.String()},
					"finish_reason": ev.FinishReason}},
				"usage": map[string]int{"prompt_tokens": ev.PromptTokens, "completion_tokens": ev.CompletionTokens,
					"total_tokens": ev.PromptTokens + ev.CompletionTokens},
			})
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Fennel-Request-Id", cr.requestID)
			w.WriteHeader(http.StatusOK)
			_, werr := w.Write(body)
			outcome := "completed"
			if werr != nil {
				outcome = "cancelled"
			}
			s.bill(cr, acc, outcome, ev.PromptTokens, ev.CompletionTokens)
			return
		}
		if err == nil && ev.Kind != "error" {
			continue
		}
		release(current)
		definite := err == nil && ev.Definite
		if count == 0 && (definite || err != nil) && !exclude[current.node] {
			exclude[current.node] = true
			next, aerr := s.dispatch(r, cr, exclude)
			if aerr == nil {
				current = next
				continue
			}
		}
		writeError(w, &apiError{status: http.StatusInternalServerError, typ: "internal_error", code: "internal", message: "engine failed"})
		return
	}
}
