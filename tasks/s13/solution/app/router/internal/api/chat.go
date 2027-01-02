// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"halyard/router/internal/billing"
	"halyard/router/internal/config"
	"halyard/router/internal/route"
)

// tuple is the serving tuple of a request (releases.md Section 5).
type tuple struct {
	Release   string  `json:"release"`
	Adapter   *string `json:"adapter"`
	Template  string  `json:"template"`
	Tokenizer string  `json:"tokenizer"`
}

// call is one chat completion request on its way through the router.
type call struct {
	started time.Time
	tenant  config.Tenant
	tag     string // X-IDD-Request-Id, the tag of all device work for the request
	key     string // names the billing unit
	session string // "" for a request that is its own session
	chat    *validated
	model   string // requested name for the metrics, "-" unless the catalog has it
	tuple   tuple
}

func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	c := &call{started: time.Now(), model: "-", tuple: tuple{Release: "-"}}
	outcome := s.serveChat(w, r, c)
	s.reg.Add("halyard_requests_total", 1, c.model, c.tuple.Release, outcome)
}

// serveChat answers the request and returns its outcome for the metrics.
func (s *Server) serveChat(w http.ResponseWriter, r *http.Request, c *call) string {
	body, refused := s.read(r, c)
	if refused != nil {
		return refused.send(w)
	}
	// The unit comes before the release: a completed request keeps its answer whatever has become of the release.
	u, stored, attempt, ok := s.units.begin(unitName(c.tenant.ID, c.key), body, c.started)
	if !ok {
		return newError(http.StatusConflict, "idempotency_conflict",
			"the key belongs to another body or to a request that is still running").send(w)
	}
	if stored != nil {
		return s.replay(w, c, stored)
	}
	executed := false
	defer func() { s.units.end(u, executed) }()

	// A new attempt of a stream that already began resumes its original admission.
	// A session may have expired, changed or never existed.
	var original string
	if u.Serving != nil {
		original = u.Serving.Release
	}
	admission, err := s.pool.Admit(r.Context(), c.chat.req.Model, c.session, original)
	if errors.Is(err, route.ErrUnknownModel) {
		if original != "" && c.chat.req.Model != original {
			return newError(http.StatusConflict, "release_unavailable", "the original release is unavailable").send(w)
		}
		return newError(http.StatusNotFound, "model_not_found", "unknown model "+c.chat.req.Model).send(w)
	}
	if err != nil {
		return "cancelled"
	}
	defer admission.End()
	if u.Serving != nil && u.Serving.Adapter != nil {
		admission.Adapter = *u.Serving.Adapter
	}
	job, refused := s.prepare(c, admission)
	if refused != nil {
		return refused.send(w)
	}
	stream, refused := s.dispatch(r.Context(), job)
	if refused != nil {
		if r.Context().Err() != nil {
			return "cancelled"
		}
		return refused.send(w)
	}
	executed = true
	defer stream.Close()
	return s.relay(w, r, c, admission, stream, u, attempt)
}

// read checks everything about the request that does not depend on a release, and returns its body.
func (s *Server) read(r *http.Request, c *call) ([]byte, *apiError) {
	if r.Method != http.MethodPost {
		return nil, newError(http.StatusMethodNotAllowed, "invalid_request", "POST required")
	}
	tenant, ok := s.authenticate(r)
	if !ok {
		return nil, newError(http.StatusUnauthorized, "invalid_api_key", "invalid API key")
	}
	c.tenant = tenant
	body, err := io.ReadAll(io.LimitReader(r.Body, s.cfg.MaxBodyBytes+1))
	if err == nil && int64(len(body)) > s.cfg.MaxBodyBytes {
		err = fmt.Errorf("the body has more than %d bytes", s.cfg.MaxBodyBytes)
	}
	if err == nil {
		c.chat, err = validate(body)
	}
	if err == nil {
		c.tag, err = optionalHeader(r, "X-IDD-Request-Id", tagPattern)
	}
	if err == nil {
		c.key, err = optionalHeader(r, "Idempotency-Key", keyPattern)
	}
	if err == nil {
		c.session, err = optionalHeader(r, "X-Halyard-Session", sessionPattern)
	}
	if err != nil {
		return nil, newError(http.StatusBadRequest, "invalid_request", err.Error())
	}
	if c.tag == "" {
		c.tag = newTag()
	}
	if c.key == "" {
		c.key = c.tag
	}
	if c.session != "" {
		c.session = tenant.ID + "\x00" + c.session // Tenants choose their session names independently.
	}
	if _, ok := s.catalog.Model(c.chat.req.Model); ok {
		c.model = c.chat.req.Model
	}
	return body, nil
}

// replay sends the stored response of an earlier attempt.
func (s *Server) replay(w http.ResponseWriter, c *call, stored *response) string {
	maps.Copy(w.Header(), stored.Header)
	w.Header().Set("X-IDD-Request-Id", c.tag)
	w.Header().Set("X-Halyard-Replay", "true")
	c.tuple.Release = stored.Header.Get("X-Halyard-Release")
	if _, err := w.Write(stored.Body); err != nil {
		return "cancelled"
	}
	if c.chat.req.Stream {
		s.reg.Observe("halyard_ttft_seconds", time.Since(c.started).Seconds(), c.tuple.Release)
	}
	s.countTokens(c, stored)
	return "success"
}

func (s *Server) countTokens(c *call, answer *response) {
	s.reg.Add("halyard_prompt_tokens_total", float64(answer.Prompt), c.tuple.Release)
	s.reg.Add("halyard_completion_tokens_total", float64(answer.Completion), c.tuple.Release)
}

// prepare fixes the serving tuple and renders the prompt for it.
func (s *Server) prepare(c *call, admission *route.Admission) (*engineRequest, *apiError) {
	release := admission.Release
	prompt, err := s.catalog.Render(s.tok, release, c.chat.req.Messages)
	if err != nil {
		return nil, newError(http.StatusBadRequest, "invalid_request", err.Error())
	}
	if len(prompt)+c.chat.maxTokens-1 > maxContext {
		return nil, newError(http.StatusBadRequest, "context_length_exceeded", "prompt and max_tokens exceed the context")
	}
	stops := slices.Clone(release.DefaultStops)
	for _, stop := range c.chat.stops {
		if !slices.Contains(stops, stop) {
			stops = append(stops, stop)
		}
	}
	if len(stops) > maxStops {
		return nil, newError(http.StatusBadRequest, "invalid_request",
			fmt.Sprintf("more than %d stop strings with the defaults of %s", maxStops, release.Name))
	}
	c.tuple = tuple{Release: release.Name, Template: release.Template, Tokenizer: release.Tokenizer}
	if admission.Adapter != "" {
		c.tuple.Adapter = &admission.Adapter
	}
	return &engineRequest{RequestID: c.tag, Release: release.Name, Adapter: admission.Adapter, Template: release.Template,
		Tokenizer: release.Tokenizer, Scope: c.tenant.Scope(), PromptTokenIDs: prompt, MaxTokens: c.chat.maxTokens,
		Temperature: c.chat.temperature, TopP: c.chat.topP, Seed: c.chat.seed, Stop: stops}, nil
}

// relay turns the events of the engine into the response. What the client learns has been stored before: with the first
// event of a stream the release of the session and the body that belongs to the key, with the end of the response also
// the response and its usage. Whatever fails later, a repeated request gets the same answer or is executed on the same
// release, and the unit is charged once.
func (s *Server) relay(w http.ResponseWriter, r *http.Request, c *call, admission *route.Admission,
	stream *engineStream, u *unit, attempt int) string {
	out := newReply(w, c)
	usage := billing.Usage{Schema: "usage-event/2", EventID: fmt.Sprintf("%s/%d/%d", u.name, c.started.UnixNano(), attempt),
		Tenant: c.tenant.ID, UnitKey: c.key, RequestID: c.tag, Attempt: attempt, Outcome: "interrupted",
		Release: c.tuple.Release, Adapter: c.tuple.Adapter, Template: c.tuple.Template,
		PromptTokens: stream.start.PromptTokens, AdmittedMS: u.Admitted.UnixMilli()}
	streaming := c.chat.req.Stream
	connected := true
	if streaming {
		if err := s.units.announce(u, c.tuple, admission.Binding()); err != nil {
			log.Printf("unit %s: the start of the response is not stored: %v", u.name, err)
			return newError(http.StatusInternalServerError, "internal", "the request could not be stored").send(w)
		}
		admission.Confirm()
		out.begin()
		connected = out.flush() == nil
	}
	var text strings.Builder
	var latest time.Time
	finish := ""
	for connected && finish == "" {
		event, err := stream.next()
		if err != nil || (event.Kind != "token" && event.Kind != "done") {
			break
		}
		if event.Kind == "done" {
			finish, usage.CompletionTokens = event.FinishReason, event.CompletionTokens
			break
		}
		now := time.Now()
		if !latest.IsZero() {
			s.pool.ObserveCadence(stream.replica, now.Sub(latest))
		} else if streaming {
			s.reg.Observe("halyard_ttft_seconds", now.Sub(c.started).Seconds(), c.tuple.Release)
		}
		latest = now
		usage.CompletionTokens++
		text.WriteString(event.Text)
		if streaming {
			out.token(event.Text)
			if connected = out.flush() == nil; connected {
				usage.DeliveredTokens++
				connected = r.Context().Err() == nil
			}
		}
	}
	usage.FinishedMS = c.started.Add(time.Since(c.started)).UnixMilli() // not before AdmittedMS if the clock is set back

	failure := newError(http.StatusBadGateway, "upstream", "the engine did not finish the response")
	if finish != "" {
		completed := usage
		completed.Outcome, completed.DeliveredTokens = "completed", usage.CompletionTokens
		answer := out.finish(finish, text.String(), completed)
		err := s.units.complete(u, answer, admission.Binding(), completed)
		if err == nil {
			admission.Confirm()
			s.report(u, completed)
			if out.flush() != nil {
				return "cancelled"
			}
			s.countTokens(c, answer)
			s.reg.Add("halyard_prefix_reused_tokens_total", float64(stream.start.CachedTokens), c.tuple.Release)
			return "success"
		}
		log.Printf("unit %s: the response is not stored: %v", u.name, err)
		failure = newError(http.StatusInternalServerError, "internal", "the response could not be stored")
	}
	if err := s.units.interrupt(u, usage); err != nil {
		log.Printf("unit %s: the usage is not stored: %v", u.name, err)
	}
	s.report(u, usage)
	if !connected || r.Context().Err() != nil {
		return "cancelled"
	}
	if streaming {
		out.fail(failure)
		return "server_error"
	}
	return failure.send(w)
}

// report hands a usage event to the ledger. The unit keeps the event until there is an answer.
func (s *Server) report(u *unit, event billing.Usage) {
	s.billing.Report(event, func() {
		if err := s.units.answered(u, event.EventID); err != nil {
			log.Printf("unit %s keeps an answered usage event: %v", u.name, err)
		}
	})
}

// reply builds a response. wire keeps all of it for the record of the unit, flush sends what is new to the client.
type reply struct {
	w       http.ResponseWriter
	c       *call
	header  http.Header
	created int64
	wire    bytes.Buffer
	sent    int
}

func newReply(w http.ResponseWriter, c *call) *reply {
	p := &reply{w: w, c: c, header: http.Header{}, created: time.Now().Unix()}
	adapter := ""
	if c.tuple.Adapter != nil {
		adapter = *c.tuple.Adapter
	}
	p.header.Set("X-Halyard-Release", c.tuple.Release)
	p.header.Set("X-Halyard-Adapter", orDash(adapter))
	p.header.Set("X-Halyard-Template", c.tuple.Template)
	p.header.Set("X-IDD-Request-Id", c.tag)
	if c.chat.req.Stream {
		p.header.Set("Content-Type", "text/event-stream")
		p.header.Set("Cache-Control", "no-cache")
	} else {
		p.header.Set("Content-Type", "application/json")
	}
	return p
}

// object adds the fields that a JSON body and every event of a stream share.
func (p *reply) object(kind string, fields map[string]any) map[string]any {
	fields["object"], fields["id"], fields["created"], fields["model"] = kind, "chatcmpl-"+p.c.tag, p.created, p.c.chat.req.Model
	return fields
}

func (p *reply) chunk(delta map[string]string, finish any) map[string]any {
	return p.object("chat.completion.chunk", map[string]any{
		"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}}})
}

func (p *reply) event(payload any) {
	p.wire.WriteString("data: ")
	json.NewEncoder(&p.wire).Encode(payload) // ends the line
	p.wire.WriteString("\n")
}

// begin adds the first event of a stream.
func (p *reply) begin() {
	first := p.chunk(map[string]string{"role": "assistant"}, nil)
	first["system_fingerprint"], first["halyard"] = p.c.tuple.Release, p.c.tuple
	p.event(first)
}

// token adds the event of one token.
func (p *reply) token(text string) {
	p.event(p.chunk(map[string]string{"content": text}, nil))
}

// finish adds the end of a stream or the whole JSON body and returns the complete response.
func (p *reply) finish(reason, text string, counts billing.Usage) *response {
	usage := map[string]int{"prompt_tokens": counts.PromptTokens, "completion_tokens": counts.CompletionTokens,
		"total_tokens": counts.PromptTokens + counts.CompletionTokens}
	if p.c.chat.req.Stream {
		p.event(p.chunk(map[string]string{}, reason))
		if options := p.c.chat.req.StreamOptions; options != nil && options.IncludeUsage {
			p.event(p.object("chat.completion.chunk", map[string]any{"choices": []any{}, "usage": usage}))
		}
		p.wire.WriteString("data: [DONE]\n\n")
	} else {
		json.NewEncoder(&p.wire).Encode(p.object("chat.completion", map[string]any{
			"system_fingerprint": p.c.tuple.Release, "halyard": p.c.tuple, "usage": usage,
			"choices": []any{map[string]any{"index": 0, "finish_reason": reason,
				"message": map[string]string{"role": "assistant", "content": text}}}}))
	}
	return &response{Header: p.header, Body: p.wire.Bytes(), Prompt: counts.PromptTokens, Completion: counts.CompletionTokens}
}

// fail ends a stream with an error in place of everything that has not been sent.
func (p *reply) fail(failure *apiError) {
	p.wire.Truncate(p.sent)
	p.event(map[string]*apiError{"error": failure})
	p.flush()
}

func (p *reply) flush() error {
	if p.sent == 0 {
		maps.Copy(p.w.Header(), p.header)
	}
	n, err := p.w.Write(p.wire.Bytes()[p.sent:])
	p.sent += n
	if err == nil && p.c.chat.req.Stream {
		err = http.NewResponseController(p.w).Flush()
	}
	return err
}
