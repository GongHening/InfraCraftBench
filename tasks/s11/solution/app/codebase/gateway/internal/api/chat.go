// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"fennel/gateway/internal/billing"
	"fennel/gateway/internal/engine"
	"fennel/gateway/internal/pd"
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
	cleanupDone  <-chan struct{}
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
		if isNull(m["content"]) || json.Unmarshal(m["role"], &role) != nil || json.Unmarshal(m["content"], &content) != nil {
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
	defer func() {
		if cr.cleanupDone == nil {
			s.unclaim(requestID)
			return
		}
		go func() {
			<-cr.cleanupDone
			s.unclaim(requestID)
		}()
	}()
	cr.requestID = requestID
	cr.tenant = tenant
	cr.engineReq.RequestID = requestID
	if cr.engineReq.Seed == nil {
		var b [8]byte
		if cr.engineReq.Temperature > 0 {
			if _, err := rand.Read(b[:]); err != nil {
				fail(&apiError{status: 500, typ: "internal_error", code: "internal", message: "unable to choose sampler seed"})
				return
			}
		}
		value := strconv.FormatInt(int64(binary.LittleEndian.Uint64(b[:])), 10)
		cr.engineReq.Seed = &value
	}
	s.metrics.Inflight(1)
	defer s.metrics.Inflight(-1)
	status = s.relay(w, r, cr)
}

// leg is one engine stream that served (part of) a request.
type leg struct {
	node        string
	address     string
	stream      *engine.Stream
	handoffDone <-chan struct{}
}

// A request keeps its original configuration across handoff and recovery.
func (s *Server) dispatch(r *http.Request, cr *chatRequest, roles map[string]string, role string, excluded map[string]bool) (*leg, *apiError) {
	replicas, _ := s.reg.Snapshot()
	skip := make(map[string]bool)
	for _, rep := range replicas {
		skip[rep.Node] = excluded[rep.Node] || (role != "" && roles[rep.Node] != role)
	}
	for {
		rep, ok := s.router.Pick(skip, cr.affinity, cr.promptBytes)
		if !ok {
			break
		}
		st, err := s.engines.Dispatch(r.Context(), rep.Address, cr.engineReq, s.cfg.DispatchTimeout)
		if err == nil {
			if st.First.Kind != "start" {
				st.Close()
				return nil, &apiError{status: 500, typ: "internal_error", code: "internal", message: "engine admission failed"}
			}
			s.router.Acquire(rep.Node)
			return &leg{node: rep.Node, address: rep.Address, stream: st}, nil
		}
		var de *engine.DispatchError
		if errors.As(err, &de) {
			if de.HandoffDone != nil {
				return nil, &apiError{status: 500, typ: "internal_error", code: "internal", message: err.Error(), handoffDone: de.HandoffDone}
			}
			if de.Retryable() {
				skip[rep.Node], excluded[rep.Node] = true, true
				continue
			}
			if de.Status == 400 {
				if de.Code == "context_length_exceeded" || de.Code == "invalid_messages" {
					return nil, invalid(de.Code, "rejected by engine")
				}
				return nil, invalid("invalid_parameter", "rejected by engine")
			}
		}
		return nil, &apiError{status: 500, typ: "internal_error", code: "internal", message: err.Error()}
	}
	return nil, &apiError{status: 503, typ: "service_unavailable_error", code: "overloaded", message: "no engine can admit the request", definite: true, retryAfter: 1}
}

type migration struct {
	prefix uint64
	ready  <-chan *leg
	cancel context.CancelFunc
}

// Keep the source stream in the ordinary relay loop. Only the prefix import
// and the request to freeze at a Step boundary run in the background.
func (s *Server) precopy(parent context.Context, source *leg, cr chatRequest, roles map[string]string,
	prefix uint64, payload json.RawMessage, known []uint32) *migration {
	ctx, cancel := context.WithCancel(parent)
	ready := make(chan *leg, 1)
	req := cr.engineReq
	req.Known = append([]uint32(nil), known...)
	req.Handoff = payload
	req.Prefill = false
	go func() {
		defer close(ready)
		skip := make(map[string]bool)
		replicas, _ := s.reg.Snapshot()
		for _, rep := range replicas {
			skip[rep.Node] = rep.Node == source.node || roles[rep.Node] != "decode"
		}
		command := engine.Migration{RequestID: req.RequestID, PrefixID: prefix, Action: "freeze"}
		for ctx.Err() == nil {
			rep, ok := s.router.Pick(skip, cr.affinity, cr.promptBytes)
			if !ok {
				break
			}
			skip[rep.Node] = true
			stream, err := s.engines.Dispatch(ctx, rep.Address, req, 2*time.Second)
			if err != nil {
				// A failed link leaves the same immutable export available
				// for a different decode worker. Never overlap the retries.
				var failed *engine.DispatchError
				if errors.As(err, &failed) && failed.HandoffDone != nil {
					<-failed.HandoffDone
				}
				continue
			}
			if stream.First.Kind != "start" || stream.First.RequestID != req.RequestID ||
				!s.engines.Migrate(ctx, source.address, command) {
				stream.Close()
				break
			}
			s.router.Acquire(rep.Node)
			ready <- &leg{node: rep.Node, address: rep.Address, stream: stream}
			return
		}
		// The source remains authoritative when no recipient is available.
		if ctx.Err() == nil {
			command.Action = "resume"
			s.engines.Migrate(ctx, source.address, command)
		}
	}()
	return &migration{prefix: prefix, ready: ready, cancel: cancel}
}

func (s *Server) relay(w http.ResponseWriter, r *http.Request, cr *chatRequest) int {
	_, view := s.reg.Snapshot()
	// Chat encoding adds BOS, the assistant role and two tokens per message.
	// The byte count is a safe upper bound on the number of content tokens.
	longPossible := cr.promptBytes+2*len(cr.engineReq.Messages)+2 >= 1024
	role := ""
	if view.Mode == "disaggregated" {
		role = "decode"
		if longPossible {
			role = "prefill"
		}
	}
	cr.engineReq.ConfigVersion = view.Version
	cr.engineReq.Prefill = role == "prefill"
	excluded := make(map[string]bool)
	current, aerr := s.dispatch(r, cr, view.Roles, role, excluded)
	if aerr != nil && aerr.status == 503 && role != "" {
		cr.engineReq.Prefill = false
		current, aerr = s.dispatch(r, cr, view.Roles, "", excluded)
	}
	if aerr != nil {
		writeError(w, aerr)
		return aerr.status
	}
	stopNow := func(l *leg) {
		l.stream.Close()
		s.router.Release(l.node)
		_ = s.engines.Cancel(l.address, cr.requestID)
	}
	stop := func(l *leg) {
		if l.handoffDone != nil {
			// The driver is already cancelling the recipient. The prefill
			// leg still owns the export until the recipient has answered.
			done := make(chan struct{})
			cr.cleanupDone = done
			go func() {
				defer close(done)
				<-l.handoffDone
				stopNow(l)
			}()
			return
		}
		stopNow(l)
	}
	var moving *migration
	discard := func() {
		if moving != nil {
			moving.cancel()
			if staged := <-moving.ready; staged != nil {
				stop(staged)
			}
			moving = nil
		}
	}
	defer func() {
		discard()
		stop(current)
	}()
	prompt := current.stream.First.PromptTokens
	admitted := time.Now()
	var text strings.Builder
	var events []uint32
	var writer *sseWriter
	committed := false
	outcome := "failed"
	defer func() {
		if committed {
			s.usage.Record(billing.Record{RequestID: cr.requestID, Tenant: cr.tenant, Model: s.cfg.Release,
				AdmittedMs: admitted.UnixMilli(), PromptTokens: prompt, CompletionTokens: len(events), Outcome: outcome})
		}
	}()
	w.Header().Set("X-Fennel-Request-Id", cr.requestID)
	if cr.stream {
		flusher, _ := w.(http.Flusher)
		writer = newSSE(w, flusher, cr.requestID, s.cfg.Release)
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(200)
		committed = true
		if writer.role() != nil {
			outcome = "cancelled"
			return 200
		}
	}
	for {
		ev, err := current.stream.Next()
		if r.Context().Err() != nil {
			outcome = "cancelled"
			return 200
		}
		if err == nil {
			switch ev.Kind {
			case "token":
				if ev.Index != len(events) {
					err = errors.New("non-contiguous engine output")
					break
				}
				if len(events) == 0 {
					s.metrics.ObserveTTFT(time.Since(admitted))
				}
				if writer != nil {
					if writer.content(ev.Text) != nil {
						outcome = "cancelled"
						return 200
					}
				} else {
					text.WriteString(ev.Text)
				}
				events = append(events, ev.TokenID)
				continue
			case "done":
				if ev.CompletionTokens != len(events) || ev.PromptTokens != prompt {
					err = errors.New("invalid engine completion counts")
					break
				}
				if writer != nil {
					if writer.finish(ev.FinishReason) != nil {
						outcome = "cancelled"
						return 200
					}
					if cr.includeUsage {
						_ = writer.usage(prompt, len(events))
					}
					_ = writer.done()
				} else {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(200)
					committed = true
					_ = json.NewEncoder(w).Encode(map[string]any{
						"id": "chatcmpl-" + cr.requestID, "object": "chat.completion", "created": admitted.Unix(), "model": s.cfg.Release,
						"choices": []any{map[string]any{"index": 0, "message": map[string]string{"role": "assistant", "content": text.String()}, "finish_reason": ev.FinishReason}},
						"usage":   map[string]int{"prompt_tokens": prompt, "completion_tokens": len(events), "total_tokens": prompt + len(events)},
					})
				}
				outcome = "completed"
				return 200
			case "precopy":
				payload, why := pd.ForwardHandoff(ev.Handoff, view.Version)
				if why == nil && moving == nil && ev.PrefixID != 0 && current.stream.RetainForHandoff() {
					moving = s.precopy(r.Context(), current, *cr, view.Roles, ev.PrefixID, payload, events)
					continue
				}
			case "tail":
				// All source tokens preceding this event have already been
				// streamed and counted. The source now holds its final block.
				if moving == nil || moving.prefix != ev.PrefixID {
					break
				}
				dest := <-moving.ready
				cancel := moving.cancel
				moving = nil
				if dest == nil {
					cancel()
					continue
				}
				install := engine.Migration{RequestID: cr.requestID, PrefixID: ev.PrefixID,
					Action: "install", Tail: ev.Tail, Known: events}
				// Drain the short final import even if the user closes the
				// stream. The source must retain its tail until it replies.
				if s.engines.Migrate(context.WithoutCancel(r.Context()), dest.address, install) {
					defer cancel()
					stop(current)
					current = dest
					continue
				}
				cancel()
				stop(dest)
				resume := engine.Migration{RequestID: cr.requestID, PrefixID: ev.PrefixID, Action: "resume"}
				if s.engines.Migrate(r.Context(), current.address, resume) {
					continue
				}
			case "handoff":
				payload, why := pd.ForwardHandoff(ev.Handoff, view.Version)
				if why == nil && current.stream.RetainForHandoff() {
					cr.engineReq.Known, cr.engineReq.Handoff, cr.engineReq.Prefill = events, payload, false
					next, refusal := s.dispatch(r, cr, view.Roles, "decode", excluded)
					cr.engineReq.Handoff = nil
					if refusal == nil {
						stop(current)
						current = next
						continue
					}
					current.handoffDone = refusal.handoffDone
				}
			default:
				// Error events and broken engine connections resume below.
			}
		}
		if r.Context().Err() != nil {
			outcome = "cancelled"
			return 200
		}
		discard()
		excluded[current.node] = true
		cr.engineReq.Known, cr.engineReq.Handoff, cr.engineReq.Prefill = events, nil, false
		next, refusal := s.dispatch(r, cr, view.Roles, "", excluded)
		if refusal == nil {
			stop(current)
			current = next
			continue
		}
		if writer != nil {
			_ = writer.fail("stream_interrupted", "all recovery engines unavailable")
			return 200
		}
		writeError(w, &apiError{status: 500, typ: "internal_error", code: "internal", message: "all recovery engines unavailable"})
		return 500
	}
}
