// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"halyard/router/internal/billing"
	"halyard/router/internal/route"
	"halyard/router/internal/tmpl"
)

// engineRequest is the private router-to-engine body (POST /v1/generate).
type engineRequest struct {
	RequestID      string          `json:"request_id"`
	Release        string          `json:"release"`
	Scope          string          `json:"scope"`
	Template       string          `json:"template"`
	Tokenizer      string          `json:"tokenizer"`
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

func (s *Server) open(ctx context.Context, replica *route.Replica, body []byte, tag, release string) (*engineStream, error) {
	if !s.pool.Reserve(replica, release) {
		return nil, &upstreamError{409, "release_unavailable", true}
	}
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

// A refused connection and a definite engine rejection are the only safe redispatches.
func (s *Server) dispatch(ctx context.Context, primary *route.Replica, body []byte, tag, release string) (*engineStream, error) {
	tried := map[string]bool{}
	candidates := append([]*route.Replica{primary}, s.pool.Eligible(release)...)
	var last error = &upstreamError{409, "release_unavailable", true}
	for _, candidate := range candidates {
		if candidate == nil || tried[candidate.Name] {
			continue
		}
		tried[candidate.Name] = true
		stream, err := s.open(ctx, candidate, body, tag, release)
		if err == nil {
			return stream, nil
		}
		var device *upstreamError
		var network *net.OpError
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.As(err, &device) && device.definite {
			if device.status != 409 && device.status != 503 {
				return nil, err
			}
		} else if errors.As(err, &network) && network.Op == "dial" {
			candidate.Avoid(2 * time.Second)
		} else {
			return nil, err
		}
		last = err
	}
	return nil, last
}

type sseWriter struct {
	w       io.Writer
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
	servedForMetric := "-"
	outcome := "client_error"
	defer func() { s.reg.Add("halyard_requests_total", 1, model, servedForMetric, outcome) }()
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
	tag, err := requestTag(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", err.Error(), true)
		return
	}
	// Match the authenticated tenant and exact body before choosing a
	// session, consulting the live release set or rendering a new prompt.
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		key = tag
	}
	unitID := tenant.ID + "\x00" + key
	name := fmt.Sprintf("%x.json", sha256.Sum256([]byte(unitID)))
	reservation, ok := s.replay.begin(name, body, started)
	if !ok {
		writeError(w, 409, "invalid_request_error", "idempotency_conflict", "key has different body or outstanding request", true)
		return
	}
	if replay := reservation.Response; replay != nil {
		model = replay.Model
		servedForMetric = replay.Header.Get("X-Halyard-Release")
		for k, values := range replay.Header {
			w.Header()[k] = append([]string{}, values...)
		}
		w.Header().Set("X-IDD-Request-Id", tag)
		w.Header().Set("X-Halyard-Replay", "true")
		if _, err := w.Write(replay.Body); err != nil {
			outcome = "cancelled"
			return
		}
		outcome = "success"
		if replay.Header.Get("Content-Type") == "text/event-stream" {
			s.reg.Observe("halyard_ttft_seconds", time.Since(started).Seconds(), servedForMetric)
		}
		s.reg.Add("halyard_prompt_tokens_total", float64(replay.Prompt), servedForMetric)
		s.reg.Add("halyard_completion_tokens_total", float64(replay.Completion), servedForMetric)
		return
	}
	admitted := false
	defer func() { s.replay.end(name, reservation, admitted) }()
	attempt := reservation.Attempt
	v, err := validate(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", err.Error(), true)
		return
	}
	model = v.req.Model
	session := r.Header.Get("X-Halyard-Session")
	if session != "" {
		session = tenant.ID + "\x00" + session
	}
	release, finishSession, err := s.pool.BeginSession(r.Context(), v.req.Model, session)
	if err != nil {
		if r.Context().Err() != nil {
			outcome = "cancelled"
			return
		}
		writeError(w, http.StatusNotFound, "invalid_request_error", "model_not_found", "unknown model "+v.req.Model, true)
		return
	}
	defer func() { finishSession(outcome == "success") }()
	catalogRelease, ok := s.catalog.Lookup(release)
	if !ok {
		writeError(w, 500, "server_error", "internal", "release absent from catalog", false)
		return
	}
	adapterName, _ := route.Adapter(v.req.Model)
	adapter := s.catalog.Adapter(release, adapterName)
	var adapterValue *string
	adapterHeader := "-"
	if adapter != "" {
		adapterValue = &adapter
		adapterHeader = adapter
	}
	tuple := map[string]any{"release": release, "adapter": adapterValue, "template": catalogRelease.Template, "tokenizer": catalogRelease.Tokenizer}
	// The router renders the chat format so that it can hash the prompt for cache affinity.
	tokens, err := s.catalog.Render(s.tok, catalogRelease, v.req.Messages)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", err.Error(), true)
		return
	}
	if len(tokens)+v.maxTokens-1 > maxContext {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "context_length_exceeded", "prompt and max_tokens exceed the context", true)
		return
	}
	stops := append([]string{}, catalogRelease.DefaultStops...)
	for _, stop := range v.stops {
		found := false
		for _, have := range stops {
			if have == stop {
				found = true
				break
			}
		}
		if !found {
			stops = append(stops, stop)
		}
	}
	if len(stops) > maxStops {
		writeError(w, 400, "invalid_request_error", "invalid_request", "too many effective stops", true)
		return
	}
	scope := tenant.CacheGroup
	if scope == "" {
		scope = tenant.ID
	}
	seed := json.RawMessage(fmt.Sprintf("%d", v.seed))
	ereq := engineRequest{RequestID: tag, Release: release, Adapter: adapter, Scope: scope, Template: catalogRelease.Template,
		Tokenizer: catalogRelease.Tokenizer, PromptTokenIDs: tokens, MaxTokens: v.maxTokens, Temperature: v.temperature, TopP: v.topP, Seed: seed, Stop: stops}
	payload, err := json.Marshal(ereq)
	if err != nil {
		outcome = "server_error"
		writeError(w, http.StatusInternalServerError, "server_error", "internal", err.Error(), false)
		return
	}
	replica, _ := s.pool.Choose(release, route.ChainHashes(tokens, s.cfg.AffinityBlocks, release, adapterHeader, catalogRelease.Template, catalogRelease.Tokenizer, scope), s.digests)
	if replica == nil {
		outcome = "server_error"
		writeError(w, http.StatusServiceUnavailable, "server_error", "overloaded", "no replica serves "+release, true)
		return
	}
	st, err := s.dispatch(r.Context(), replica, payload, tag, release)
	if err != nil {
		outcome = "server_error"
		var ue *upstreamError
		if errors.As(err, &ue) && ue.status == 409 {
			writeError(w, 409, "server_error", ue.code, ue.Error(), ue.definite)
			return
		}
		if errors.As(err, &ue) && ue.status == http.StatusServiceUnavailable {
			writeError(w, http.StatusServiceUnavailable, "server_error", "overloaded", ue.Error(), ue.definite)
			return
		}
		writeError(w, http.StatusBadGateway, "server_error", "upstream", err.Error(), false)
		return
	}
	admitted = true
	defer st.Close()
	servedForMetric = release

	created := time.Now().Unix()
	responseID := "chatcmpl-" + tag
	w.Header().Set("X-Halyard-Release", release)
	w.Header().Set("X-Halyard-Adapter", adapterHeader)
	w.Header().Set("X-Halyard-Template", catalogRelease.Template)
	w.Header().Set("X-IDD-Request-Id", tag)
	includeUsage := v.req.StreamOptions != nil && v.req.StreamOptions.IncludeUsage
	var wire bytes.Buffer
	var sw *sseWriter
	if v.req.Stream {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		sw = &sseWriter{w: io.MultiWriter(w, &wire), flusher: flusher, id: responseID, model: v.req.Model, created: created}
		if err := sw.event(map[string]any{"system_fingerprint": release, "halyard": tuple,
			"choices": []any{map[string]any{"index": 0, "delta": map[string]string{"role": "assistant"}, "finish_reason": nil}}}); err != nil {
			outcome = "cancelled"
			return
		}
	}
	var text bytes.Buffer
	events, produced, delivered, finish := 0, 0, 0, ""
	lastToken := time.Time{}
	for {
		ev, err := st.next()
		if err != nil {
			break
		}
		if ev.Kind == "token" {
			if events == 0 && sw != nil {
				s.reg.Observe("halyard_ttft_seconds", time.Since(started).Seconds(), release)
			}
			if !lastToken.IsZero() {
				s.pool.ObserveCadence(st.replica, time.Since(lastToken))
			}
			lastToken = time.Now()
			events++
			text.WriteString(ev.Text)
			if sw != nil {
				if err := sw.event(map[string]any{"choices": []any{map[string]any{"index": 0,
					"delta": map[string]string{"content": ev.Text}, "finish_reason": nil}}}); err != nil {
					outcome = "cancelled"
					break
				}
				if r.Context().Err() != nil {
					outcome = "cancelled"
					break
				}
				delivered++
			}
			continue
		}
		if ev.Kind == "done" {
			finish = ev.FinishReason
			produced = ev.CompletionTokens
		}
		break
	}
	usage := usageObject(st.start.PromptTokens, produced)
	completed := false
	defer func() {
		billOutcome := "interrupted"
		if completed {
			billOutcome = "completed"
			delivered = produced
		} else if produced < events {
			produced = events
		}
		eventID := fmt.Sprintf("%x/%d", sha256.Sum256([]byte(fmt.Sprintf("%s/%s/%d", unitID, tag, started.UnixNano()))), attempt)
		s.billing.Report(billing.Usage{Schema: "usage-event/2", EventID: eventID, Tenant: tenant.ID, UnitKey: key, RequestID: tag, Attempt: attempt,
			Outcome: billOutcome, Release: release, Adapter: adapterValue, Template: catalogRelease.Template, PromptTokens: st.start.PromptTokens,
			CompletionTokens: produced, DeliveredTokens: delivered, AdmittedMS: started.UnixMilli(), FinishedMS: time.Now().UnixMilli()})
	}()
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
	// Earlier stream frames were forwarded live. Commit a full replayable
	// answer before making its terminating frames (or JSON body) visible.
	sent := wire.Len()
	if sw != nil {
		sw.w, sw.flusher = &wire, nil
		sw.event(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]string{}, "finish_reason": finish}}})
		if includeUsage {
			sw.event(map[string]any{"choices": []any{}, "usage": usage})
		}
		wire.WriteString("data: [DONE]\n\n")
	} else {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(&wire).Encode(map[string]any{
			"id": responseID, "object": "chat.completion", "created": created, "model": v.req.Model,
			"system_fingerprint": release, "halyard": tuple,
			"choices": []any{map[string]any{"index": 0, "message": map[string]string{"role": "assistant", "content": text.String()},
				"finish_reason": finish}},
			"usage": usage,
		})
	}
	result := &cachedResponse{Header: w.Header().Clone(), Body: wire.Bytes(), Model: model,
		Prompt: usage["prompt_tokens"], Completion: usage["completion_tokens"]}
	if err := s.replay.commit(name, reservation, result); err != nil {
		outcome = "server_error"
		if sw != nil {
			sw.w = w
			sw.event(map[string]any{"error": apiError{Type: "server_error", Code: "internal", Message: "could not store response"}})
		} else {
			writeError(w, http.StatusInternalServerError, "server_error", "internal", "could not store response", false)
		}
		return
	}
	completed = true
	if _, err := w.Write(result.Body[sent:]); err != nil {
		outcome = "cancelled"
		return
	}
	outcome = "success"
	s.reg.Add("halyard_prompt_tokens_total", float64(result.Prompt), release)
	s.reg.Add("halyard_completion_tokens_total", float64(result.Completion), release)
	s.reg.Add("halyard_prefix_reused_tokens_total", float64(st.start.CachedTokens), release)
}
