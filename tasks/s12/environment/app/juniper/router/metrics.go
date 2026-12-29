// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"fmt"
	"io"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

var latencyBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30}

// Metrics are the router's Prometheus counters.
type Metrics struct {
	mu       sync.Mutex
	outcomes map[string]int64
	buckets  []int64
	sum      float64
	count    int64
	attempts atomic.Int64
	retries  atomic.Int64
}

// NewMetrics creates zeroed metrics.
func NewMetrics() *Metrics {
	return &Metrics{outcomes: map[string]int64{}, buckets: make([]int64, len(latencyBuckets))}
}

// Observe records one answered chat request: its outcome and its total latency.
func (m *Metrics) Observe(outcome string, elapsed time.Duration) {
	seconds := elapsed.Seconds()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.outcomes[outcome]++
	for i, bound := range latencyBuckets {
		if seconds <= bound {
			m.buckets[i]++
		}
	}
	m.sum += seconds
	m.count++
}

// Write renders the text exposition format.
func (m *Metrics) Write(w io.Writer, catalogRevision int64, healthy int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	outcomes := make([]string, 0, len(m.outcomes))
	for outcome := range m.outcomes {
		outcomes = append(outcomes, outcome)
	}
	sort.Strings(outcomes)
	fmt.Fprintln(w, "# TYPE juniper_router_requests_total counter")
	for _, outcome := range outcomes {
		fmt.Fprintf(w, "juniper_router_requests_total{outcome=%q} %d\n", outcome, m.outcomes[outcome])
	}
	fmt.Fprintln(w, "# TYPE juniper_router_request_seconds histogram")
	for i, bound := range latencyBuckets {
		fmt.Fprintf(w, "juniper_router_request_seconds_bucket{le=\"%g\"} %d\n", bound, m.buckets[i])
	}
	fmt.Fprintf(w, "juniper_router_request_seconds_bucket{le=\"+Inf\"} %d\n", m.count)
	fmt.Fprintf(w, "juniper_router_request_seconds_sum %g\n", m.sum)
	fmt.Fprintf(w, "juniper_router_request_seconds_count %d\n", m.count)
	fmt.Fprintln(w, "# TYPE juniper_router_backend_attempts_total counter")
	fmt.Fprintf(w, "juniper_router_backend_attempts_total %d\n", m.attempts.Load())
	fmt.Fprintln(w, "# TYPE juniper_router_retries_total counter")
	fmt.Fprintf(w, "juniper_router_retries_total %d\n", m.retries.Load())
	fmt.Fprintln(w, "# TYPE juniper_router_catalog_revision gauge")
	fmt.Fprintf(w, "juniper_router_catalog_revision %d\n", catalogRevision)
	fmt.Fprintln(w, "# TYPE juniper_router_healthy_engines gauge")
	fmt.Fprintf(w, "juniper_router_healthy_engines %d\n", healthy)
}
