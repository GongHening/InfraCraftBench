// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package metrics renders the gateway's own metrics. Engines are scraped at their own addresses:
// a sum over all targets would count a series twice if the gateway repeated it.
package metrics

import (
	"fmt"
	"io"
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
}

var ttftBuckets = []float64{0.1, 0.25, 0.5, 1, 2, 4, 8, 16, 32}

// New returns an empty registry.
func New() *Metrics {
	return &Metrics{
		requests: map[string]uint64{},
		ttftHist: make([]uint64, len(ttftBuckets)),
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

// Render writes the gateway's series.
func (m *Metrics) Render(w io.Writer) {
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
}
