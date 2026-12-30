// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"fmt"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var latencyBuckets = [...]float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30}

type histogram struct {
	buckets [len(latencyBuckets)]int64
	count   int64
	sum     float64
}

func (h *histogram) observe(elapsed time.Duration) {
	seconds := elapsed.Seconds()
	for i, bound := range latencyBuckets {
		if seconds <= bound {
			h.buckets[i]++
		}
	}
	h.count++
	h.sum += seconds
}

// write renders the histogram with one label.
func (h *histogram) write(w io.Writer, name, label, value string) {
	for i, bound := range latencyBuckets {
		fmt.Fprintf(w, "%s_bucket{%s=%q,le=\"%g\"} %d\n", name, label, value, bound, h.buckets[i])
	}
	fmt.Fprintf(w, "%s_bucket{%s=%q,le=\"+Inf\"} %d\n", name, label, value, h.count)
	fmt.Fprintf(w, "%s_sum{%s=%q} %g\n", name, label, value, h.sum)
	fmt.Fprintf(w, "%s_count{%s=%q} %d\n", name, label, value, h.count)
}

type requestLabels struct {
	tenant  string
	outcome string
}

// Metrics are the router's Prometheus counters.
type Metrics struct {
	mu       sync.Mutex
	requests map[requestLabels]int64
	latency  map[string]*histogram // By outcome.
	ttft     [2]histogram          // The second one is for requests that waited for an adapter load.

	attempts       atomic.Int64
	retries        atomic.Int64
	engineFailures atomic.Int64
}

// NewMetrics creates zeroed metrics.
func NewMetrics() *Metrics {
	return &Metrics{requests: map[requestLabels]int64{}, latency: map[string]*histogram{}}
}

// request counts an answered chat request and the time that it took.
func (m *Metrics) request(tenant, outcome string, elapsed time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests[requestLabels{tenant, outcome}]++
	if m.latency[outcome] == nil {
		m.latency[outcome] = &histogram{}
	}
	m.latency[outcome].observe(elapsed)
}

// firstContent records the time to the first content of a successful answer.
func (m *Metrics) firstContent(cold bool, elapsed time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cold {
		m.ttft[1].observe(elapsed)
	} else {
		m.ttft[0].observe(elapsed)
	}
}

// Write renders the text exposition format.
func (m *Metrics) Write(w io.Writer, healthyEngines int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fmt.Fprintln(w, "# TYPE juniper_requests_total counter")
	for labels, value := range m.requests {
		fmt.Fprintf(w, "juniper_requests_total{tenant=%q,outcome=%q} %d\n", labels.tenant, labels.outcome, value)
	}
	fmt.Fprintln(w, "# TYPE juniper_ttft_seconds histogram")
	for i := range m.ttft {
		m.ttft[i].write(w, "juniper_ttft_seconds", "cold", strconv.FormatBool(i == 1))
	}
	fmt.Fprintln(w, "# TYPE juniper_router_request_seconds histogram")
	for outcome, latency := range m.latency {
		latency.write(w, "juniper_router_request_seconds", "outcome", outcome)
	}
	for _, metric := range []struct {
		name, kind string
		value      int64
	}{
		{"juniper_router_backend_attempts_total", "counter", m.attempts.Load()},
		{"juniper_router_retries_total", "counter", m.retries.Load()},
		{"juniper_router_engine_failures_total", "counter", m.engineFailures.Load()},
		{"juniper_router_healthy_engines", "gauge", int64(healthyEngines)},
	} {
		fmt.Fprintf(w, "# TYPE %s %s\n%s %d\n", metric.name, metric.kind, metric.name, metric.value)
	}
}
