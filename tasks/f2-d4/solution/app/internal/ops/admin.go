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

const (
	flushTimeout   = 4500 * time.Millisecond // the card allows 5000 ms from the moment the request is completely sent while the server is ready
	figuresTimeout = time.Second             // a replica that does not say how it is within this time counts as down
)

// Replicas is what the admin API needs from the fleet (implemented by fleet.Fleet).
type Replicas interface {
	Started() bool
	BlockTokens() int // the size of a KV block; 0 before the first replica has started
	Flush(ctx context.Context) (kvBlocksUsed int, err error)
	Figures(ctx context.Context) (sum shared.Figures, up bool) // up: at least one replica has answered
}

// Admin serves the admin API of interfaces/admin.yaml (/healthz, /readyz, the KV view and flush) and GET /metrics of
// interfaces/observability.md, each for the whole deployment. It is a plain handler without state of its own.
type Admin struct {
	kvPath       string // admin.prefix + "/kv"
	overloaded   string // errors.overloaded: the type of every 503
	replicas     Replicas
	m            *Metrics
	ready        func() bool
	log          *slog.Logger
	flushTimeout time.Duration
}

// NewAdmin returns the admin handler. ready reports whether /readyz answers 200.
func NewAdmin(p *params.Params, replicas Replicas, m *Metrics, ready func() bool, log *slog.Logger) *Admin {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Admin{
		kvPath:       strings.TrimSuffix(p.Admin.Prefix, "/") + "/kv",
		overloaded:   p.Errors.Overloaded,
		replicas:     replicas,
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
			figures, _ := a.figures(r)
			var b bytes.Buffer
			a.m.Write(&b, figures)
			w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
			w.Write(b.Bytes())
		}
	case a.kvPath:
		if allowed(w, r, http.MethodGet) {
			a.view(w, r)
		}
	case a.kvPath + "/flush":
		if allowed(w, r, http.MethodPost) {
			a.flush(w)
		}
	default:
		writeError(w, http.StatusNotFound, "invalid_request_error", "not found")
	}
}

func (a *Admin) figures(r *http.Request) (shared.Figures, bool) {
	ctx, cancel := context.WithTimeout(r.Context(), figuresTimeout)
	defer cancel()
	return a.replicas.Figures(ctx)
}

// view answers with the blocks that the prefix caches of the replicas hold, all blocks, and the size of a block once it is known.
func (a *Admin) view(w http.ResponseWriter, r *http.Request) {
	figures, up := a.figures(r)
	if !up {
		a.unavailable(w, "no replica is up")
		return
	}
	view := map[string]int{"prefix_cache_blocks": figures.CacheBlocks, "kv_blocks_used": figures.KVBlocksUsed}
	if n := a.replicas.BlockTokens(); n > 0 {
		view["block_tokens"] = n
	}
	writeJSON(w, http.StatusOK, view)
}

// flush releases every block that no request needs and answers with the number of blocks still held. While no replica has a model, or
// when one does not answer within flushTimeout, the answer is a 503 (admin.yaml: while the server is not ready it MAY).
func (a *Admin) flush(w http.ResponseWriter) {
	if !a.replicas.Started() {
		a.unavailable(w, "model not loaded yet")
		return
	}
	// The replicas are asked on a context of its own: a client that goes away must not leave the flush half done.
	ctx, cancel := context.WithTimeout(context.Background(), a.flushTimeout)
	defer cancel()
	used, err := a.replicas.Flush(ctx)
	if err != nil {
		a.log.Warn("kv flush failed", "error", err.Error())
		a.unavailable(w, "the flush did not complete")
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"kv_blocks_used": used})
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
