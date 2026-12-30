// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"fmt"
	"io"
	"sort"
	"sync"
)

type requestLabels struct {
	tenant string
	code   string
}

// Metrics holds the gateway counters exposed on /metrics.
type Metrics struct {
	mu       sync.Mutex
	replica  string
	requests map[requestLabels]uint64
	usageErr uint64
}

// NewMetrics creates the registry of one replica.
func NewMetrics(replica string) *Metrics {
	return &Metrics{replica: replica, requests: make(map[requestLabels]uint64)}
}

// Request counts a finished request.
func (m *Metrics) Request(tenant, code string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests[requestLabels{tenant: tenant, code: code}]++
}

// UsageFailure counts attempts to report a usage event that billing did not confirm.
func (m *Metrics) UsageFailure() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.usageErr++
}

// Render writes the Prometheus text format.
func (m *Metrics) Render(w io.Writer, cachedKeys, healthyEngines, pendingUsage int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	labels := make([]requestLabels, 0, len(m.requests))
	for l := range m.requests {
		labels = append(labels, l)
	}
	sort.Slice(labels, func(i, j int) bool {
		a, b := labels[i], labels[j]
		if a.tenant != b.tenant {
			return a.tenant < b.tenant
		}
		return a.code < b.code
	})
	fmt.Fprintln(w, "# HELP lf_gateway_requests_total Finished requests.")
	fmt.Fprintln(w, "# TYPE lf_gateway_requests_total counter")
	for _, l := range labels {
		fmt.Fprintf(w, "lf_gateway_requests_total{replica=%q,tenant=%q,code=%q} %d\n", m.replica, l.tenant, l.code, m.requests[l])
	}
	fmt.Fprintln(w, "# TYPE lf_gateway_usage_delivery_failures_total counter")
	fmt.Fprintf(w, "lf_gateway_usage_delivery_failures_total{replica=%q} %d\n", m.replica, m.usageErr)
	fmt.Fprintln(w, "# TYPE lf_gateway_usage_pending gauge")
	fmt.Fprintf(w, "lf_gateway_usage_pending{replica=%q} %d\n", m.replica, pendingUsage)
	fmt.Fprintln(w, "# TYPE lf_gateway_key_cache_entries gauge")
	fmt.Fprintf(w, "lf_gateway_key_cache_entries{replica=%q} %d\n", m.replica, cachedKeys)
	fmt.Fprintln(w, "# TYPE lf_gateway_engines_healthy gauge")
	fmt.Fprintf(w, "lf_gateway_engines_healthy{replica=%q} %d\n", m.replica, healthyEngines)
}
