// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"halyard/router/internal/billing"
	"halyard/router/internal/config"
	"halyard/router/internal/route"
	"halyard/router/internal/tmpl"
)

// engineRequest is the private router-to-engine body (POST /v1/generate).
type engineRequest struct {
	RequestID      string          `json:"request_id"`
	Release        string          `json:"release"`
	Adapter        string          `json:"adapter,omitempty"`
	PromptTokenIDs []uint32        `json:"prompt_token_ids,omitempty"`
	Messages       []tmpl.Message  `json:"messages,omitempty"`
	MaxTokens      int             `json:"max_tokens"`
	Temperature    float64         `json:"temperature"`
	TopP           float64         `json:"top_p"`
	Seed           json.RawMessage `json:"seed"`
	Stop           []string        `json:"stop,omitempty"`
}

// engineEvent is one NDJSON line of the engine's response.
type engineEvent struct {
	Kind             string `json:"kind"`
	Index            int    `json:"index"`
	TokenID          uint32 `json:"token_id"`
	Text             string `json:"text"`
	FinishReason     string `json:"finish_reason"`
	PromptTokens     int    `json:"prompt_tokens"`
	CachedTokens     int    `json:"cached_tokens"`
	CompletionTokens int    `json:"completion_tokens"`
	Status           int    `json:"status"`
	Code             string `json:"code"`
	Definite         bool   `json:"definite"`
}

type upstreamError struct {
	status   int
	code     string
	definite bool
}

func (e *upstreamError) Error() string { return fmt.Sprintf("engine status %d %s", e.status, e.code) }

type engineStream struct {
	resp    *http.Response
	reader  *bufio.Reader
	replica *route.Replica
	cancel  context.CancelFunc
	start   engineEvent
}

func (st *engineStream) Close() {
	st.resp.Body.Close()
	st.cancel()
	st.replica.Done()
}

func (st *engineStream) next() (engineEvent, error) {
	var ev engineEvent
	line, err := st.reader.ReadBytes('\n')
	if len(bytes.TrimSpace(line)) == 0 {
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		return ev, err
	}
	if jerr := json.Unmarshal(line, &ev); jerr != nil {
		return ev, jerr
	}
	return ev, nil
}

func (s *Server) open(ctx context.Context, replica *route.Replica, body []byte, tag string) (*engineStream, error) {
	replica.Acquire()
	cctx, cancel := context.WithCancel(ctx)
	fail := func(err error) (*engineStream, error) {
		cancel()
		replica.Done()
		return nil, err
	}
	req, err := http.NewRequestWithContext(cctx, http.MethodPost, replica.URL+"/v1/generate", bytes.NewReader(body))
	if err != nil {
		return fail(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-IDD-Request-Id", tag)
	timer := time.AfterFunc(time.Duration(s.cfg.FirstByteTimeoutMS)*time.Millisecond, cancel)
	resp, err := s.engines.Do(req)
	if err != nil {
		timer.Stop()
		return fail(err)
	}
	if resp.StatusCode != http.StatusOK {
		timer.Stop()
		var ev engineEvent
		json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&ev)
		resp.Body.Close()
		return fail(&upstreamError{status: resp.StatusCode, code: ev.Code, definite: ev.Definite})
	}
	st := &engineStream{resp: resp, reader: bufio.NewReader(resp.Body), replica: replica, cancel: cancel}
	start, err := st.next()
	timer.Stop()
	if err != nil {
		resp.Body.Close()
		return fail(err)
	}
	if start.Kind != "start" {
		resp.Body.Close()
		return fail(&upstreamError{status: start.Status, code: start.Code, definite: start.Definite})
	}
	st.start = start
	return st, nil
}

// dispatch sends the request to the chosen replica. Engines that were just reloaded can take a few
// seconds before they stream, so one hedged attempt goes to the least busy other replica.
func (s *Server) dispatch(ctx context.Context, primary *route.Replica, body []byte, tag string) (*engineStream, error) {
	st, err := s.open(ctx, primary, body, tag)
	if err == nil {
		return st, nil
	}
	if ctx.Err() != nil {
		return nil, err
	}
	others := s.pool.AnyActive(primary.Name)
	if len(others) == 0 {
		return nil, err
	}
	second := others[0]
	for _, o := range others[1:] {
		if o.Inflight() < second.Inflight() {
			second = o
		}
	}
	log.Printf("request %s: %s failed (%v), retrying on %s", tag, primary.Name, err, second.Name)
	return s.open(ctx, second, body, tag)
}

type sseWriter struct {
	w       http.ResponseWriter
	flusher http.Flusher
	id      string
	model   string
	created int64
}

func (sw *sseWriter) event(payload map[string]any) error {
	payload["id"], payload["model"], payload["created"] = sw.id, sw.model, sw.created
	payload["object"] = "chat.completion.chunk"
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(sw.w, "data: %s\n\n", data); err != nil {
		return err
	}
	if sw.flusher != nil {
		sw.flusher.Flush()
	}
	return nil
}

func usageObject(prompt, completion int) map[string]int {
	return map[string]int{"prompt_tokens": prompt, "completion_tokens": completion, "total_tokens": prompt + completion}
}

func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	model := "-"
	outcome := "client_error"
	defer func() { s.reg.Add("halyard_requests_total", 1, model, outcome) }()
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "invalid_request_error", "invalid_request", "POST required", true)
		return
	}
	tenant, ok := s.authenticate(r)
	if !ok {
		writeError(w, http.StatusUnauthorized, "authentication_error", "invalid_api_key", "invalid API key", true)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, s.cfg.MaxBodyBytes+1))
	if err != nil || int64(len(body)) > s.cfg.MaxBodyBytes {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", "body too large or unreadable", true)
		return
	}
	v, err := validate(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", err.Error(), true)
		return
	}
	model = v.req.Model
	release, err := s.pool.PickRelease(v.req.Model)
	if errors.Is(err, route.ErrUnknownModel) {
		writeError(w, http.StatusNotFound, "invalid_request_error", "model_not_found", "unknown model "+v.req.Model, true)
		return
	}
	adapter, _ := route.Adapter(v.req.Model)
	tag, err := requestTag(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", err.Error(), true)
		return
	}
	// The router renders the chat format so that it can hash the prompt for cache affinity.
	tokens, err := tmpl.Render(s.tok, v.req.Messages)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", err.Error(), true)
		return
	}
	if len(tokens)+v.maxTokens-1 > maxContext {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "context_length_exceeded", "prompt and max_tokens exceed the context", true)
		return
	}
	_, version, _ := config.SplitRelease(release)
	seed := json.RawMessage(fmt.Sprintf("%d", v.seed))
	ereq := engineRequest{RequestID: tag, Release: version, Adapter: adapter, MaxTokens: v.maxTokens,
		Temperature: v.temperature, TopP: v.topP, Seed: seed, Stop: v.stops}
	if version == "v1" {
		ereq.PromptTokenIDs = tokens
	} else {
		ereq.Messages = v.req.Messages
	}
	payload, err := json.Marshal(ereq)
	if err != nil {
		outcome = "server_error"
		writeError(w, http.StatusInternalServerError, "server_error", "internal", err.Error(), false)
		return
	}
	replica, _ := s.pool.Choose(release, route.ChainHashes(tokens, s.cfg.AffinityBlocks), s.digests)
	if replica == nil {
		outcome = "server_error"
		writeError(w, http.StatusServiceUnavailable, "server_error", "overloaded", "no replica serves "+release, true)
		return
	}
	st, err := s.dispatch(r.Context(), replica, payload, tag)
	if err != nil {
		outcome = "server_error"
		var ue *upstreamError
		if errors.As(err, &ue) && ue.status == http.StatusServiceUnavailable {
			writeError(w, http.StatusServiceUnavailable, "server_error", "overloaded", ue.Error(), ue.definite)
			return
		}
		writeError(w, http.StatusBadGateway, "server_error", "upstream", err.Error(), false)
		return
	}
	defer st.Close()
	s.reg.Add("halyard_cache_hit_tokens_total", float64(st.start.CachedTokens), model)

	created := time.Now().Unix()
	responseID := "chatcmpl-" + tag
	w.Header().Set("X-Halyard-Model", v.req.Model)
	w.Header().Set("X-IDD-Request-Id", tag)
	includeUsage := v.req.StreamOptions != nil && v.req.StreamOptions.IncludeUsage
	var sw *sseWriter
	if v.req.Stream {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		sw = &sseWriter{w: w, flusher: flusher, id: responseID, model: v.req.Model, created: created}
		if err := sw.event(map[string]any{"system_fingerprint": fingerprint,
			"choices": []any{map[string]any{"index": 0, "delta": map[string]string{"role": "assistant"}, "finish_reason": nil}}}); err != nil {
			outcome = "cancelled"
			return
		}
	}
	var text bytes.Buffer
	events, finish := 0, ""
	for {
		ev, err := st.next()
		if err != nil {
			break
		}
		if ev.Kind == "token" {
			if events == 0 {
				s.reg.Observe("halyard_ttft_seconds", time.Since(started).Seconds())
			}
			events++
			text.WriteString(ev.Text)
			if sw != nil {
				if err := sw.event(map[string]any{"choices": []any{map[string]any{"index": 0,
					"delta": map[string]string{"content": ev.Text}, "finish_reason": nil}}}); err != nil {
					outcome = "cancelled"
					break
				}
			}
			continue
		}
		if ev.Kind == "done" {
			finish = ev.FinishReason
		}
		break
	}
	// Usage is counted where the prompt was rendered: the router's tokens and the events it relayed.
	usage := usageObject(len(tokens), events)
	if events > 0 || finish != "" {
		s.billing.Report(billing.Usage{RequestID: tag, Tenant: tenant.ID, Model: v.req.Model, Messages: v.req.Messages,
			Text: text.String(), Stream: v.req.Stream, FinishReason: finish, FinishedMS: time.Now().UnixMilli()})
	}
	if outcome == "cancelled" {
		return
	}
	if finish == "" {
		outcome = "server_error"
		if sw != nil {
			sw.event(map[string]any{"error": apiError{Type: "server_error", Code: "upstream", Message: "engine stream ended"}})
			return
		}
		writeError(w, http.StatusBadGateway, "server_error", "upstream", "engine stream ended", false)
		return
	}
	outcome = "success"
	s.reg.Add("halyard_prompt_tokens_total", float64(usage["prompt_tokens"]), model)
	s.reg.Add("halyard_completion_tokens_total", float64(usage["completion_tokens"]), model)
	if sw != nil {
		sw.event(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]string{}, "finish_reason": finish}}})
		if includeUsage {
			sw.event(map[string]any{"choices": []any{}, "usage": usage})
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
		if sw.flusher != nil {
			sw.flusher.Flush()
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"id": responseID, "object": "chat.completion", "created": created, "model": v.req.Model,
		"system_fingerprint": fingerprint,
		"choices": []any{map[string]any{"index": 0, "message": map[string]string{"role": "assistant", "content": text.String()},
			"finish_reason": finish}},
		"usage": usage,
	})
}
