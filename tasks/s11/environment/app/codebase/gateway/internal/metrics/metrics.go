// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package metrics renders the gateway's metrics and, for dashboards that scrape only the
// gateway, re-exports the engines' series.
package metrics

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

// Metrics holds the gateway's own series.
type Metrics struct {
	mu        sync.Mutex
	requests  map[string]uint64 // "route\x00code"
	inflight  int64
	ttftSum   float64
	ttftCount uint64
	ttftHist  []uint64

	fedMu    sync.Mutex
	fedCache map[string]fedEntry
	client   *http.Client
}

type fedEntry struct {
	at   time.Time
	body string
}

var ttftBuckets = []float64{0.1, 0.25, 0.5, 1, 2, 4, 8, 16, 32}

// New returns an empty registry.
func New() *Metrics {
	return &Metrics{
		requests: map[string]uint64{},
		ttftHist: make([]uint64, len(ttftBuckets)),
		fedCache: map[string]fedEntry{},
		client:   &http.Client{Timeout: 2 * time.Second},
	}
}

// CountRequest counts a finished HTTP request.
func (m *Metrics) CountRequest(route string, code int) {
	m.mu.Lock()
	m.requests[route+"\x00"+fmt.Sprint(code)]++
	m.mu.Unlock()
}

// Inflight adjusts the in-flight gauge.
func (m *Metrics) Inflight(delta int64) {
	m.mu.Lock()
	m.inflight += delta
	m.mu.Unlock()
}

// ObserveTTFT records a time to first token.
func (m *Metrics) ObserveTTFT(d time.Duration) {
	s := d.Seconds()
	m.mu.Lock()
	for i, le := range ttftBuckets {
		if s <= le {
			m.ttftHist[i]++
		}
	}
	m.ttftSum += s
	m.ttftCount++
	m.mu.Unlock()
}

// Render writes the gateway's series and the federated engine series.
func (m *Metrics) Render(w io.Writer, engines []string) {
	m.mu.Lock()
	keys := make([]string, 0, len(m.requests))
	for k := range m.requests {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	fmt.Fprintln(w, "# HELP fennel_http_requests_total Gateway requests by route and status.")
	fmt.Fprintln(w, "# TYPE fennel_http_requests_total counter")
	for _, k := range keys {
		parts := strings.SplitN(k, "\x00", 2)
		fmt.Fprintf(w, "fennel_http_requests_total{route=%q,code=%q} %d\n", parts[0], parts[1], m.requests[k])
	}
	fmt.Fprintln(w, "# HELP fennel_inflight_requests Chat completions in flight at the gateway.")
	fmt.Fprintln(w, "# TYPE fennel_inflight_requests gauge")
	fmt.Fprintf(w, "fennel_inflight_requests %d\n", m.inflight)
	fmt.Fprintln(w, "# HELP fennel_ttft_seconds Time to first token at the gateway.")
	fmt.Fprintln(w, "# TYPE fennel_ttft_seconds histogram")
	for i, le := range ttftBuckets {
		fmt.Fprintf(w, "fennel_ttft_seconds_bucket{le=\"%g\"} %d\n", le, m.ttftHist[i])
	}
	fmt.Fprintf(w, "fennel_ttft_seconds_bucket{le=\"+Inf\"} %d\n", m.ttftCount)
	fmt.Fprintf(w, "fennel_ttft_seconds_sum %g\n", m.ttftSum)
	fmt.Fprintf(w, "fennel_ttft_seconds_count %d\n", m.ttftCount)
	m.mu.Unlock()

	for _, addr := range engines {
		body := m.federate(addr)
		scanner := bufio.NewScanner(strings.NewReader(body))
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "fennel_") {
				fmt.Fprintln(w, line)
			}
		}
	}
}

// federate fetches an engine's metrics, cached for two seconds.
func (m *Metrics) federate(addr string) string {
	m.fedMu.Lock()
	entry, ok := m.fedCache[addr]
	m.fedMu.Unlock()
	if ok && time.Since(entry.at) < 2*time.Second {
		return entry.body
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/metrics", nil)
	if err != nil {
		return ""
	}
	resp, err := m.client.Do(req)
	if err != nil {
		return entry.body
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return entry.body
	}
	m.fedMu.Lock()
	m.fedCache[addr] = fedEntry{at: time.Now(), body: string(raw)}
	m.fedMu.Unlock()
	return string(raw)
}
