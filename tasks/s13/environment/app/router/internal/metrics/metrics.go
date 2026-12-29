// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package metrics is a small Prometheus text-format registry (no client library is vendored).
package metrics

import (
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"sync"
)

// Registry holds counters, gauges and histograms keyed by metric name and label values.
type Registry struct {
	mu         sync.Mutex
	help       map[string]string
	kinds      map[string]string
	labelNames map[string][]string
	values     map[string]map[string]float64
	buckets    map[string][]float64
	histCounts map[string]map[string][]uint64
	histSums   map[string]map[string]float64
}

// New returns an empty registry.
func New() *Registry {
	return &Registry{help: map[string]string{}, kinds: map[string]string{}, labelNames: map[string][]string{},
		values: map[string]map[string]float64{}, buckets: map[string][]float64{},
		histCounts: map[string]map[string][]uint64{}, histSums: map[string]map[string]float64{}}
}

// Declare registers a metric family.
func (r *Registry) Declare(name, kind, help string, labels ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.kinds[name], r.help[name], r.labelNames[name] = kind, help, labels
	r.values[name] = map[string]float64{}
}

// DeclareHistogram registers a histogram family with upper bounds.
func (r *Registry) DeclareHistogram(name, help string, bounds []float64, labels ...string) {
	r.Declare(name, "histogram", help, labels...)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.buckets[name] = bounds
	r.histCounts[name] = map[string][]uint64{}
	r.histSums[name] = map[string]float64{}
}

func key(values []string) string { return strings.Join(values, "\x00") }

// Add increases a counter.
func (r *Registry) Add(name string, delta float64, labels ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if m := r.values[name]; m != nil {
		m[key(labels)] += delta
	}
}

// Set sets a gauge.
func (r *Registry) Set(name string, value float64, labels ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if m := r.values[name]; m != nil {
		m[key(labels)] = value
	}
}

// Observe records one histogram sample.
func (r *Registry) Observe(name string, value float64, labels ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	bounds, ok := r.buckets[name]
	if !ok {
		return
	}
	k := key(labels)
	counts := r.histCounts[name][k]
	if counts == nil {
		counts = make([]uint64, len(bounds)+1)
		r.histCounts[name][k] = counts
	}
	for i, b := range bounds {
		if value <= b {
			counts[i]++
		}
	}
	counts[len(bounds)]++
	r.histSums[name][k] += value
	r.values[name][k] = 0
}

func escape(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	return strings.ReplaceAll(v, `"`, `\"`)
}

func labelText(names []string, k string, extra ...string) string {
	var parts []string
	if k != "" || len(names) > 0 {
		values := strings.Split(k, "\x00")
		for i, n := range names {
			if i < len(values) {
				parts = append(parts, fmt.Sprintf(`%s="%s"`, n, escape(values[i])))
			}
		}
	}
	for i := 0; i+1 < len(extra); i += 2 {
		parts = append(parts, fmt.Sprintf(`%s="%s"`, extra[i], escape(extra[i+1])))
	}
	if len(parts) == 0 {
		return ""
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func number(v float64) string {
	if math.IsInf(v, 1) {
		return "+Inf"
	}
	return fmt.Sprintf("%g", v)
}

// Write renders the registry in text format 0.0.4.
func (r *Registry) Write(w io.Writer) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	names := make([]string, 0, len(r.kinds))
	for n := range r.kinds {
		names = append(names, n)
	}
	sort.Strings(names)
	var b strings.Builder
	for _, n := range names {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s %s\n", n, r.help[n], n, r.kinds[n])
		keys := make([]string, 0, len(r.values[n]))
		for k := range r.values[n] {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if r.kinds[n] != "histogram" {
				fmt.Fprintf(&b, "%s%s %s\n", n, labelText(r.labelNames[n], k), number(r.values[n][k]))
				continue
			}
			counts := r.histCounts[n][k]
			for i, bound := range r.buckets[n] {
				fmt.Fprintf(&b, "%s_bucket%s %d\n", n, labelText(r.labelNames[n], k, "le", number(bound)), counts[i])
			}
			total := counts[len(r.buckets[n])]
			fmt.Fprintf(&b, "%s_bucket%s %d\n", n, labelText(r.labelNames[n], k, "le", "+Inf"), total)
			fmt.Fprintf(&b, "%s_sum%s %s\n", n, labelText(r.labelNames[n], k), number(r.histSums[n][k]))
			fmt.Fprintf(&b, "%s_count%s %d\n", n, labelText(r.labelNames[n], k), total)
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}
