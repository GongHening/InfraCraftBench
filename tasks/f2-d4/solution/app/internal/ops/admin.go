// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ops

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"f2ref/internal/params"
	"f2ref/internal/shared"
)

// flushTimeout is how long a flush may take before the answer is a 503: the card allows 5000 ms from the moment the request is
// completely sent while the server is ready.
const flushTimeout = 4500 * time.Millisecond

// Admin serves the admin API of interfaces/admin.yaml (/healthz, /readyz and the KV flush) and GET /metrics of
// interfaces/observability.md. It is a plain handler without state of its own: readiness and the flush belong to the engine.
type Admin struct {
	flushPath    string // admin.prefix + "/kv/flush"
	overloaded   string // errors.overloaded: the type of every 503
	eng          shared.Engine
	m            *Metrics
	ready        func() bool
	log          *slog.Logger
	flushTimeout time.Duration
}

// NewAdmin returns the admin handler. ready reports whether /readyz answers 200 (the caller: the model is loaded, the device is not
// faulted and the server is not shutting down); nil means the engine's Loaded.
func NewAdmin(p *params.Params, eng shared.Engine, m *Metrics, ready func() bool, log *slog.Logger) *Admin {
	if ready == nil {
		ready = eng.Loaded
	}
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &Admin{
		flushPath:    strings.TrimSuffix(p.Admin.Prefix, "/") + "/kv/flush",
		overloaded:   p.Errors.Overloaded,
		eng:          eng,
		m:            m,
		ready:        ready,
		log:          log,
		flushTimeout: flushTimeout,
	}
}

// Handler is the handler of the admin listener. Any other path answers 404 and any other method 405, both with the JSON error
// object of the API; neither is counted anywhere.
func (a *Admin) Handler() http.Handler { return http.HandlerFunc(a.serve) }

func (a *Admin) serve(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/healthz":
		if allowed(w, r, http.MethodGet, http.MethodHead) {
			writeText(w, http.StatusOK, "ok\n")
		}
	case "/readyz":
		if allowed(w, r, http.MethodGet, http.MethodHead) {
			if a.ready() {
				writeText(w, http.StatusOK, "ready\n")
			} else {
				writeText(w, http.StatusServiceUnavailable, "not ready\n")
			}
		}
	case "/metrics":
		if allowed(w, r, http.MethodGet, http.MethodHead) {
			var b bytes.Buffer
			a.m.Write(&b)
			w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
			w.Write(b.Bytes())
		}
	case "/internal/route":
		a.routeState(w, r)
	case strings.TrimSuffix(a.flushPath, "/flush"):
		a.cacheView(w, r)
	case a.flushPath:
		if allowed(w, r, http.MethodPost) {
			a.flush(w)
		}
	default:
		writeError(w, http.StatusNotFound, "invalid_request_error", "not found")
	}
}

// flush releases every block that no request needs and answers with the number of blocks still held. While the engine has not
// started, or when it does not answer within flushTimeout, the answer is a 503 (admin.yaml: while the server is not ready it MAY).
func (a *Admin) flush(w http.ResponseWriter) {
	if !a.eng.Started() {
		a.unavailable(w, "model not loaded yet")
		return
	}
	// The engine is asked on a context of its own: a client that goes away must not leave the flush half done.
	ctx, cancel := context.WithTimeout(context.Background(), a.flushTimeout)
	defer cancel()
	type result struct {
		used int
		err  error
	}
	done := make(chan result, 1)
	go func() {
		used, err := a.eng.Flush(ctx)
		done <- result{used, err}
	}()
	select {
	case res := <-done:
		if res.err != nil {
			a.log.Warn("kv flush failed", "error", res.err.Error())
			a.unavailable(w, "flush failed: "+res.err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]int{"kv_blocks_used": res.used})
	case <-ctx.Done():
		a.log.Warn("kv flush timed out", "timeout_ms", a.flushTimeout.Milliseconds())
		a.unavailable(w, "flush did not complete in time")
	}
}

func (a *Admin) unavailable(w http.ResponseWriter, msg string) {
	w.Header().Set("Retry-After", "1")
	writeError(w, http.StatusServiceUnavailable, a.overloaded, msg)
}

// allowed reports whether the method of r is one of methods; otherwise it has answered 405 with an Allow header.
func allowed(w http.ResponseWriter, r *http.Request, methods ...string) bool {
	for _, m := range methods {
		if r.Method == m {
			return true
		}
	}
	w.Header().Set("Allow", strings.Join(methods, ", "))
	writeError(w, http.StatusMethodNotAllowed, "invalid_request_error", "method not allowed")
	return false
}

func writeText(w http.ResponseWriter, code int, s string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(code)
	io.WriteString(w, s)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	b, _ := json.Marshal(v)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	w.Write(append(b, '\n'))
}

// writeError writes the error object of interfaces/openai-subset.md Section 10 with all four members.
func writeError(w http.ResponseWriter, code int, typ, msg string) {
	writeJSON(w, code, map[string]any{"error": map[string]any{"message": msg, "type": typ, "param": nil, "code": nil}})
}
