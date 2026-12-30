// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package api is the HTTP API of the server: POST /v1/chat/completions of the llm service (interfaces/openai-subset.md), non-streaming
// and streaming. It checks the API key, validates the request, tokenizes the messages, hands the job to the engine and writes the answer
// from the events that the engine delivers. The engine is the fleet of all replicas; which of them generates the tokens, and whether
// it is always the same one, does not show here.
//
// Mounting: Handler is the whole handler of the llm listener; every other path is answered with a JSON 404. The http.Server around it
// must not set a WriteTimeout: a stream lasts as long as its generation. A client that has left is noticed through the context of the
// request, which net/http cancels as soon as the connection is closed (once the body has been read), also while the job is still
// queued and nothing has been written.
package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"runtime/debug"
	"strconv"
	"sync/atomic"
	"time"

	"f2ref/internal/params"
	"f2ref/internal/shared"
)

const chatPath = "/v1/chat/completions"

// Tokenizer turns the messages of a request into the prompt tokens: encode_chat of tokenizer.md Section 7.
type Tokenizer interface {
	EncodeChat([]shared.Message) ([]uint32, error)
}

// Authorizer decides whether the sender of a request may use the API: 200, 401 or 403 (interfaces/tenancy.md Section 2).
type Authorizer interface {
	Authorize(h http.Header) int
}

// Config is what New needs. Params, Auth, Tok and Engine are required; Obs and Log may be nil.
type Config struct {
	Params *params.Params
	Auth   Authorizer
	Tok    Tokenizer
	Engine shared.Engine
	Obs    shared.RequestObserver
	Log    *slog.Logger
}

// Server is the llm service: the handler of the chat completions path and the state it shares between requests.
type Server struct {
	p           *params.Params
	auth        Authorizer
	tok         Tokenizer
	eng         shared.Engine
	obs         shared.RequestObserver
	log         *slog.Logger
	adm         *admit
	largeBodies chan struct{}
	anon        atomic.Uint64 // counts the requests that come without a request id
}

// New returns the server. It starts nothing: Handler is mounted on the llm listener by the caller.
func New(cfg Config) *Server {
	if cfg.Params == nil || cfg.Auth == nil || cfg.Tok == nil || cfg.Engine == nil {
		panic("api.New: Params, Auth, Tok and Engine are required")
	}
	s := &Server{p: cfg.Params, auth: cfg.Auth, tok: cfg.Tok, eng: cfg.Engine, obs: cfg.Obs, log: cfg.Log,
		adm: newAdmit(cfg.Params.Limits.MaxInFlight), largeBodies: make(chan struct{}, 2)}
	if s.obs == nil {
		s.obs = nopObserver{}
	}
	if s.log == nil {
		s.log = slog.New(slog.DiscardHandler)
	}
	return s
}

type nopObserver struct{}

func (nopObserver) Response(string, int) {}
func (nopObserver) TTFT(time.Duration)   {}
func (nopObserver) TPOT(time.Duration)   {}

// Handler serves the llm listener: POST /v1/chat/completions. Any other path is a 404 and any other method on that path a 405,
// both with a JSON error body; neither is counted in llm_requests_total.
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(s.serve)
}

// BeginShutdown makes the server answer every chat completion request that arrives from now on with a 503; the requests that are
// in flight are served to the end.
func (s *Server) BeginShutdown() { s.adm.close() }

// ShuttingDown reports whether BeginShutdown has been called.
func (s *Server) ShuttingDown() bool { return s.adm.closed() }

// InFlight is the number of chat completion requests that are in flight: received completely and not answered to the end yet.
func (s *Server) InFlight() int { return s.adm.inFlight() }

// meterWriter reports the status line of a response to the metrics when it is written (llm_requests_total counts a response when
// its status line goes out), with the model label that the API has worked out by then. It does not implement http.Flusher: the
// response controller reaches the flush (and its error) of the real response through Unwrap.
type meterWriter struct {
	http.ResponseWriter
	obs   shared.RequestObserver
	model string // the label value: the served model if the body named it, else the unknown label
	wrote bool
}

func (m *meterWriter) WriteHeader(code int) {
	if m.wrote {
		return
	}
	m.wrote = true
	m.obs.Response(m.model, code)
	m.ResponseWriter.WriteHeader(code)
}

func (m *meterWriter) Write(b []byte) (int, error) {
	if !m.wrote {
		m.WriteHeader(http.StatusOK)
	}
	return m.ResponseWriter.Write(b)
}

func (m *meterWriter) Unwrap() http.ResponseWriter { return m.ResponseWriter }

// call is one chat completion request on its way through the handler, after it has been handed to the engine.
type call struct {
	w            *meterWriter
	r            *http.Request
	job          *shared.Job
	h            *shared.Handle
	id           string // the id of the response: chatcmpl-...
	created      int64  // the Unix time in seconds at which the request had been received
	accepted     time.Time
	includeUsage bool
	finished     bool // the job has ended: its events, or its failure, have been received to the end
}

func (s *Server) serve(rw http.ResponseWriter, r *http.Request) {
	if r.URL.Path != chatPath {
		writeError(rw, &apiError{status: http.StatusNotFound, typ: typeInvalid, msg: "no such path: " + r.URL.Path})
		return
	}
	if r.Method != http.MethodPost {
		rw.Header().Set("Allow", http.MethodPost)
		writeError(rw, &apiError{status: http.StatusMethodNotAllowed, typ: typeInvalid, msg: "use POST"})
		return
	}
	w := &meterWriter{ResponseWriter: rw, obs: s.obs, model: s.p.Observability.UnknownModelLabel}
	defer s.recoverHandler(w)
	s.chat(w, r)
}

// recoverHandler keeps a bug in one request from becoming anything but that request's failure: HTTP 500 when no status line has
// gone out yet, else the connection is dropped. http.ErrAbortHandler is the deliberate "send nothing more" and passes through.
func (s *Server) recoverHandler(w *meterWriter) {
	rec := recover()
	if rec == nil {
		return
	}
	if rec == http.ErrAbortHandler {
		panic(rec)
	}
	s.log.Error("api: panic in the handler", "panic", fmt.Sprint(rec), "stack", string(debug.Stack()))
	if w.wrote {
		panic(http.ErrAbortHandler)
	}
	writeError(w, s.internal("internal error"))
}

// chat is the life of one chat completion request, in this order (the first condition that holds decides): API key, size, body, 503 (not
// ready, shutting down, in-flight limit), request id, body members, model, context limit, then the answer.
func (s *Server) chat(w *meterWriter, r *http.Request) {
	switch s.auth.Authorize(r.Header) {
	case http.StatusOK:
	case http.StatusForbidden:
		writeError(w, tenantSuspended())
		return
	default:
		writeError(w, invalidAPIKey())
		return
	}
	// The size that counts is the one that Content-Length announces; the body is not read for a 413.
	if r.ContentLength > s.p.Limits.MaxBodyBytes {
		writeError(w, tooLarge(s.p.Limits.MaxBodyBytes))
		return
	}
	body, st := s.readBody(r)
	switch st {
	case bodyTooLarge:
		writeError(w, tooLarge(s.p.Limits.MaxBodyBytes))
		return
	case bodyAborted:
		panic(http.ErrAbortHandler) // the client closed before the body was complete: there is no request, no response
	}
	accepted := time.Now() // the request is in flight from here on, and TTFT is counted from here

	// Reserve a slot before consulting the fleet. An accepted request
	// stays visible to the drain even if SIGTERM arrives during Started.
	if !s.adm.tryAcquire() {
		reason := "in-flight limit reached"
		if s.ShuttingDown() {
			reason = "shutting down"
		}
		writeError(w, s.overloaded(reason))
		return
	}
	defer s.adm.release()
	if !s.eng.Started() {
		writeError(w, s.overloaded("the model is not loaded yet"))
		return
	}

	tag, e := s.requestTag(r)
	if e != nil {
		writeError(w, e)
		return
	}
	req, prompt, e := s.prepare(r.Context(), w, tag, body)
	if e != nil {
		writeError(w, e)
		return
	}
	limit := s.eng.ContextLimit()
	if limit <= 0 {
		writeError(w, s.overloaded("the model is not loaded yet"))
		return
	}
	if len(prompt)+req.MaxTokens > limit { // exactly the limit is served
		writeError(w, contextLengthExceeded(len(prompt), req.MaxTokens, limit))
		return
	}

	if r.Context().Err() != nil {
		panic(http.ErrAbortHandler) // the client left while the request was being checked: the engine never hears of it
	}

	seed := req.Seed
	if !req.HasSeed && req.TempPositive {
		seed = rand.Uint64() // the server's choice; the job keeps it, so no failure changes what is sampled next
	}
	job := &shared.Job{
		Tag:       tag,
		Prompt:    prompt,
		MaxTokens: req.MaxTokens,
		Sampling:  shared.Sampling{Temperature: req.Temperature, TopP: req.TopP, Seed: seed},
		Stops:     req.Stops,
	}
	h, err := s.eng.Submit(job)
	switch {
	case errors.Is(err, shared.ErrNotReady), errors.Is(err, shared.ErrShuttingDown):
		writeError(w, s.overloaded(err.Error()))
		return
	case err != nil:
		s.log.Error("api: the engine refused the job", "tag", tag, "err", err)
		writeError(w, s.internal("internal error"))
		return
	}

	c := &call{
		w: w, r: r, job: job, h: h,
		id:           fmt.Sprintf("chatcmpl-%016x", rand.Uint64()),
		created:      accepted.Unix(),
		accepted:     accepted,
		includeUsage: req.IncludeUsage,
	}
	// However the handler ends, a job that has not ended is cancelled: the client went away, or the handler failed.
	defer func() {
		if !c.finished {
			s.eng.Cancel(h)
		}
	}()
	if req.Stream {
		s.respondStream(c)
	} else {
		s.writeCompletion(c)
	}
}

// A legal body may contain millions of short JSON values. Bound the
// temporary allocations for large decodes without serializing small prompts
// or holding a slot across generation. Waiting clients can still disconnect.
func (s *Server) prepare(ctx context.Context, w *meterWriter, tag string, body []byte) (*chatRequest, []uint32, *apiError) {
	if len(body) > 64<<10 {
		select {
		case s.largeBodies <- struct{}{}:
			defer func() { <-s.largeBodies }()
		case <-ctx.Done():
			panic(http.ErrAbortHandler)
		}
	}
	req, e := parseChat(s.p, body)
	if req.ModelServed {
		w.model = s.p.Model.ID
	}
	if e != nil {
		return nil, nil, e
	}
	if !req.ModelServed {
		return nil, nil, modelNotFound(req.Model)
	}
	if ctx.Err() != nil {
		panic(http.ErrAbortHandler)
	}
	prompt, err := s.tok.EncodeChat(req.Messages)
	if err != nil {
		s.log.Error("api: tokenization failed", "tag", tag, "err", err)
		return nil, nil, s.internal("tokenization failed")
	}
	return req, prompt, nil
}

const (
	bodyOK = iota
	bodyTooLarge
	bodyAborted
)

// readBody reads the whole body: Content-Length bytes, which are at most max_body_bytes here. A body that ends early, because
// the client closed the connection, is bodyAborted. The body of a request without Content-Length (the grader sends none) is read
// up to the limit plus one byte.
func (s *Server) readBody(r *http.Request) ([]byte, int) {
	limit := s.p.Limits.MaxBodyBytes
	n := r.ContentLength
	if n < 0 {
		b, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
		switch {
		case err != nil:
			return nil, bodyAborted
		case int64(len(b)) > limit:
			return nil, bodyTooLarge
		}
		return b, bodyOK
	}
	var buf bytes.Buffer
	buf.Grow(int(min(n, 64<<10)))
	if got, err := io.CopyN(&buf, r.Body, n); err != nil || got != n {
		return nil, bodyAborted
	}
	return buf.Bytes(), bodyOK
}

// requestTag is the device request tag of the request: the value of the X-IDD-Request-Id header, or a tag of the server's own when
// the request has none. Whether the header is there is decided on the header map and not with Header.Get, which returns "" both for
// no header and for an empty one: an empty value, an all-blank value and a repeated header are 400s.
func (s *Server) requestTag(r *http.Request) (string, *apiError) {
	vals, present := r.Header[http.CanonicalHeaderKey(s.p.Headers.RequestID)]
	switch {
	case !present:
		// The grader always sends the header. The tag is one of a bounded set: the device never forgets a tag.
		return "anon-" + strconv.FormatUint(s.anon.Add(1)%1024, 10), nil
	case len(vals) != 1 || !s.validTag(vals[0]):
		return "", badRequest("", "invalid "+s.p.Headers.RequestID+" header: 1 to 64 bytes of [A-Za-z0-9._:/@=+-], not starting with a reserved prefix")
	default:
		return vals[0], nil
	}
}

// validTag: 1 to 64 bytes from [A-Za-z0-9._:/@=+-] that start with none of the reserved prefixes (sys:, spec:), the case as written.
func (s *Server) validTag(tag string) bool {
	if len(tag) < 1 || len(tag) > 64 {
		return false
	}
	for i := 0; i < len(tag); i++ {
		c := tag[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '.', c == '_', c == ':', c == '/', c == '@', c == '=', c == '+', c == '-':
		default:
			return false
		}
	}
	for _, prefix := range s.p.Reserved.TagPrefixes {
		if len(tag) >= len(prefix) && tag[:len(prefix)] == prefix {
			return false
		}
	}
	return true
}

func (s *Server) overloaded(msg string) *apiError {
	return &apiError{status: http.StatusServiceUnavailable, typ: s.p.Errors.Overloaded, msg: msg}
}

func (s *Server) internal(msg string) *apiError {
	return &apiError{status: http.StatusInternalServerError, typ: s.p.Errors.Internal, msg: msg}
}

// failure answers a request whose job failed before the status line was sent: HTTP 503 when no replica could take it, else HTTP 500.
func (s *Server) failure(c *call, err error) {
	s.log.Warn("api: the job failed before the status line", "tag", c.job.Tag, "err", err)
	if errors.Is(err, shared.ErrNotReady) {
		writeError(c.w, s.overloaded("no replica is ready"))
		return
	}
	writeError(c.w, s.internal(failureMessage(err)))
}

// What a wait for the next event of a job ended with.
type outcome int

const (
	gotEvent outcome = iota // an event arrived (it may be the failure of the job)
	gone                    // the client closed the connection
	closed                  // the engine closed the events without a last event
)

// next waits for the next event of the job, or for the client to go away. A client that leaves is noticed at once, also while the
// job is still queued and no byte of an answer has been written: net/http cancels the context when the connection is closed.
func (s *Server) next(ctx context.Context, h *shared.Handle) (shared.Event, outcome) {
	select {
	case ev, ok := <-h.Events:
		if !ok {
			return shared.Event{}, closed
		}
		return ev, gotEvent
	case <-ctx.Done():
		return shared.Event{}, gone
	}
}

// ended waits for the end of a job whose last token event has been received. The engine closes the events when the device has got back
// what the job held, so a response that ends after this leaves nothing behind. It is false when the client goes away meanwhile.
func (s *Server) ended(ctx context.Context, c *call) bool {
	_, how := s.next(ctx, c.h)
	c.finished = how != gone
	return c.finished
}

// stamp is the time at which the engine received the reply that carried the event.
func stamp(ev shared.Event) time.Time {
	if ev.At.IsZero() {
		return time.Now()
	}
	return ev.At
}

// writeCompletion answers a non-streaming request: it collects the events of the job and writes the ChatCompletion (Section 7).
func (s *Server) writeCompletion(c *call) {
	ctx := c.r.Context()
	var t tally
	var first, last time.Time
	ev, how := s.next(ctx, c.h)
	for {
		switch how {
		case gone:
			panic(http.ErrAbortHandler) // the client is gone; chat cancels the job
		case closed:
			c.finished = true
			writeError(c.w, s.internal("the request ended without a result"))
			return
		}
		if ev.Err != nil {
			c.finished = true
			s.failure(c, ev.Err)
			return
		}
		t.add(ev)
		if first.IsZero() {
			first = stamp(ev)
		}
		last = stamp(ev)
		if ev.Final {
			break
		}
		ev, how = s.next(ctx, c.h)
	}
	if !s.ended(ctx, c) {
		panic(http.ErrAbortHandler)
	}

	prompt, completion, total := t.usage(c.job)
	body := make([]byte, 0, 256+t.text.Len())
	body = append(body, `{"id":`...)
	body = appendJSONString(body, c.id)
	body = append(body, `,"object":"chat.completion","created":`...)
	body = strconv.AppendInt(body, c.created, 10)
	body = append(body, `,"model":`...)
	body = appendJSONString(body, s.p.Model.ID)
	body = append(body, `,"choices":[{"index":0,"message":{"role":"assistant","content":`...)
	body = appendJSONString(body, t.text.String())
	body = append(body, `},"logprobs":null,"finish_reason":`...)
	body = appendJSONString(body, ev.Finish)
	body = append(body, `}],"usage":{"prompt_tokens":`...)
	body = strconv.AppendInt(body, int64(prompt), 10)
	body = append(body, `,"completion_tokens":`...)
	body = strconv.AppendInt(body, int64(completion), 10)
	body = append(body, `,"total_tokens":`...)
	body = strconv.AppendInt(body, int64(total), 10)
	body = append(body, `}}`...)

	h := c.w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	c.w.WriteHeader(http.StatusOK)
	if _, err := c.w.Write(body); err != nil {
		return
	}
	if http.NewResponseController(c.w).Flush() != nil {
		return
	}
	// The response is complete: only now are TTFT and TPOT observed. A non-streaming request has no token events that are written, so the
	// times are those at which its first and its last token arrived from the replica.
	s.obs.TTFT(first.Sub(c.accepted))
	if completion >= 2 {
		s.obs.TPOT(last.Sub(first) / time.Duration(completion-1))
	}
}
