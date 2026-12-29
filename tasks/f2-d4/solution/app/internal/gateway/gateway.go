// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package gateway runs the public chat and administration listeners. A worker owns
// exactly one device. The gateway learns its readiness, prefix matches and measured
// Step speed through the worker's HTTP listener.
package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"f2ref/internal/ops"
	"f2ref/internal/params"
	"f2ref/internal/prefix"
	"f2ref/internal/shared"
)

type Tenant struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	APIKey string `json:"api_key"`
}

type Worker struct {
	Node  string `json:"node"`
	LLM   string `json:"llm"`
	Admin string `json:"admin"`
}

type RoutingState struct {
	Ready     bool    `json:"ready"`
	HitBlocks int     `json:"hit_blocks"`
	Slowdown  float64 `json:"slowdown"`
}

type Tokenizer interface {
	EncodeChat([]shared.Message) ([]uint32, error)
}

type Gateway struct {
	params     *params.Params
	tokenizer  Tokenizer
	width      int
	workers    []Worker
	byKey      map[string]Tenant
	client     *http.Client
	slots      chan struct{}
	metrics    *ops.Metrics
	closing    atomic.Bool
	mu         sync.Mutex
	active     []int
	next       int
	dispatched uint64
}

func New(p *params.Params, tok Tokenizer, width int, workers []Worker, tenants []Tenant) (*Gateway, error) {
	if width < 1 || len(workers) == 0 {
		return nil, errors.New("no usable replica or block size")
	}
	g := &Gateway{params: p, tokenizer: tok, width: width, workers: workers, byKey: make(map[string]Tenant),
		slots: make(chan struct{}, p.Limits.MaxInFlight), metrics: ops.NewMetrics(p), active: make([]int, len(workers)),
		client: &http.Client{Transport: &http.Transport{DialContext: (&net.Dialer{Timeout: 700 * time.Millisecond}).DialContext,
			MaxIdleConnsPerHost: 128, MaxIdleConns: 512, IdleConnTimeout: 60 * time.Second, DisableCompression: true}}}
	for _, t := range tenants {
		if t.APIKey == "" || t.ID == "" || (t.Status != "active" && t.Status != "suspended") {
			return nil, errors.New("invalid tenant inventory")
		}
		if _, ok := g.byKey[t.APIKey]; ok {
			return nil, errors.New("duplicate tenant key")
		}
		g.byKey[t.APIKey] = t
	}
	return g, nil
}

func (g *Gateway) Authenticate(h http.Header) (Tenant, int) {
	auth := h.Values("Authorization")
	if len(auth) != 1 || len(auth[0]) < 8 || !strings.EqualFold(auth[0][:6], "Bearer") || auth[0][6] != ' ' {
		return Tenant{}, http.StatusUnauthorized
	}
	t, ok := g.byKey[auth[0][7:]]
	if !ok {
		return Tenant{}, http.StatusUnauthorized
	}
	if t.Status == "suspended" {
		return t, http.StatusForbidden
	}
	return t, http.StatusOK
}

type Lease struct {
	Worker  Worker
	Index   int
	release func()
}

func (l *Lease) Done() { l.release() }

// Route reserves one placement. Re-compute the match on every worker because
// eviction, preemption, flush and device resets can change it between requests.
func (g *Gateway) Route(ctx context.Context, t Tenant, prompt []uint32, model string) *Lease {
	return g.route(ctx, t, prompt, model, -1)
}

func (g *Gateway) route(ctx context.Context, t Tenant, prompt []uint32, model string, omit int) *Lease {
	keys := prefix.Keys(model, prompt, g.width)
	if len(prompt) > 0 && len(prompt)%g.width == 0 {
		keys = keys[:len(keys)-1]
	}
	payload, _ := json.Marshal(keys)
	states := make([]RoutingState, len(g.workers))
	var wg sync.WaitGroup
	for i, worker := range g.workers {
		if i == omit {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			probe, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
			defer cancel()
			resp, err := g.request(probe, worker.Admin, "/internal/route", http.MethodPost, payload)
			if err != nil {
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode == 200 {
				_ = json.NewDecoder(resp.Body).Decode(&states[i])
			}
		}()
	}
	wg.Wait()
	g.mu.Lock()
	defer g.mu.Unlock()
	best := -1
	bestCost := math.Inf(1)
	g.dispatched++
	for j := range states {
		i := (j + g.next) % len(states)
		s := states[i]
		if !s.Ready {
			continue
		}
		miss := max(0, len(prompt)-s.HitBlocks*g.width)
		cost := (0.10 + 0.20*float64(g.active[i]) + 0.00007*float64(miss)) * max(1, s.Slowdown)
		// Occasionally send real client traffic to the slower device so that
		// its own next Step can show that normal speed has returned.
		if s.Slowdown > 1.6 {
			if g.dispatched%32 == 0 {
				cost = 0
			} else {
				cost += 10
			}
		}
		if cost < bestCost {
			best, bestCost = i, cost
		}
	}
	if best < 0 {
		return nil
	}
	g.next = (best + 1) % len(states)
	g.active[best]++
	return &Lease{Worker: g.workers[best], Index: best, release: sync.OnceFunc(func() { g.mu.Lock(); g.active[best]--; g.mu.Unlock() })}
}

func (g *Gateway) request(ctx context.Context, addr, path, method string, body []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://"+addr+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	return g.client.Do(req)
}

func errorObject(status int, typ, code string) map[string]any {
	var detail any
	if code != "" {
		detail = code
	}
	return map[string]any{"error": map[string]any{"message": http.StatusText(status), "type": typ, "param": nil, "code": detail}}
}

func (g *Gateway) reject(w http.ResponseWriter, status int, typ, code string) {
	if status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	if status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "1")
	}
	g.metrics.Response(g.params.Observability.UnknownModelLabel, status)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	obj := errorObject(status, typ, code)
	_ = json.NewEncoder(w).Encode(obj)
}

func (g *Gateway) BeginShutdown() { g.closing.Store(true) }

func (g *Gateway) Chat() http.Handler { return http.HandlerFunc(g.chat) }

func (g *Gateway) chat(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/v1/chat/completions" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		w.WriteHeader(405)
		return
	}
	tenant, status := g.Authenticate(r.Header)
	switch status {
	case http.StatusUnauthorized:
		g.reject(w, status, "invalid_request_error", "invalid_api_key")
		return
	case http.StatusForbidden:
		g.reject(w, status, "permission_error", "tenant_suspended")
		return
	}
	if g.closing.Load() {
		g.reject(w, 503, g.params.Errors.Overloaded, "")
		return
	}
	select {
	case g.slots <- struct{}{}:
		defer func() { <-g.slots }()
	default:
		g.reject(w, 503, g.params.Errors.Overloaded, "")
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, g.params.Limits.MaxBodyBytes))
	if err != nil {
		var oversized *http.MaxBytesError
		if errors.As(err, &oversized) {
			g.reject(w, 413, "invalid_request_error", "")
		}
		return
	}
	var body struct {
		Model    string
		Messages []shared.Message
	}
	var tokens []uint32
	if json.Unmarshal(raw, &body) == nil && len(body.Messages) > 0 {
		tokens, _ = g.tokenizer.EncodeChat(body.Messages)
	}
	ctx := r.Context()
	omit := -1
	for attempt := 0; attempt < 2; attempt++ {
		lease := g.route(ctx, tenant, tokens, body.Model, omit)
		if lease == nil {
			break
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+lease.Worker.LLM+r.URL.Path, bytes.NewReader(raw))
		if err != nil {
			lease.Done()
			break
		}
		req.Header = r.Header.Clone()
		for _, h := range []string{"Authorization", "Connection", "Transfer-Encoding", "Expect", "Proxy-Connection"} {
			req.Header.Del(h)
		}
		req.Header.Set("X-F2-Tenant", tenant.ID)
		result, err := g.client.Do(req)
		if err != nil {
			lease.Done()
			if ctx.Err() != nil {
				return
			}
			var netErr *net.OpError
			if !errors.As(err, &netErr) || netErr.Op != "dial" {
				g.reject(w, 500, g.params.Errors.Internal, "")
				return
			}
			omit = lease.Index
			continue
		}
		g.relay(w, result)
		result.Body.Close()
		lease.Done()
		return
	}
	if ctx.Err() == nil {
		g.reject(w, 503, g.params.Errors.Overloaded, "")
	}
}

func (g *Gateway) relay(w http.ResponseWriter, resp *http.Response) {
	for k, values := range resp.Header {
		if k == "Connection" || k == "Transfer-Encoding" {
			continue
		}
		w.Header()[k] = values
	}
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			w.Header().Del("Content-Length")
			g.reject(w, 500, g.params.Errors.Internal, "")
			return
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(body)
		return
	}
	w.Header().Del("Content-Length")
	w.WriteHeader(resp.StatusCode)
	ctrl := http.NewResponseController(w)
	reader := bufio.NewReader(resp.Body)
	for {
		data, err := reader.ReadString('\n')
		if err != nil {
			break
		}
		blank, err := reader.ReadString('\n')
		if err != nil || blank != "\n" {
			break
		}
		if _, err = io.WriteString(w, data+blank); err != nil {
			return
		}
		if ctrl.Flush() != nil {
			return
		}
		if data == "data: [DONE]\n" || strings.HasPrefix(data, "data: {\"error\":") {
			return
		}
	}
	fault, _ := json.Marshal(errorObject(500, g.params.Errors.Internal, ""))
	_, _ = io.WriteString(w, "data: "+string(fault)+"\n\n")
	_ = ctrl.Flush()
}
