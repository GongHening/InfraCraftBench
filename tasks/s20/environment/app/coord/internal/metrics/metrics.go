// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package metrics is a minimal Prometheus text-format registry.
package metrics

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
)

type family struct {
	name   string
	help   string
	kind   string
	labels []string
	values map[string]float64
	keys   map[string][]string
}

// Registry holds counters and gauges. Values live in memory only.
type Registry struct {
	mu       sync.Mutex
	families map[string]*family
	order    []string
}

// New creates an empty registry.
func New() *Registry { return &Registry{families: map[string]*family{}} }

func (r *Registry) define(kind, name, help string, labels []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.families[name]; ok {
		return
	}
	r.families[name] = &family{name: name, help: help, kind: kind, labels: labels,
		values: map[string]float64{}, keys: map[string][]string{}}
	r.order = append(r.order, name)
}

// Counter declares a counter family.
func (r *Registry) Counter(name, help string, labels ...string) { r.define("counter", name, help, labels) }

// Gauge declares a gauge family.
func (r *Registry) Gauge(name, help string, labels ...string) { r.define("gauge", name, help, labels) }

func (r *Registry) update(name string, values []string, apply func(float64) float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f, ok := r.families[name]
	if !ok || len(values) != len(f.labels) {
		panic("metrics: unknown family or label arity for " + name)
	}
	key := strings.Join(values, "\x00")
	f.values[key] = apply(f.values[key])
	f.keys[key] = append([]string(nil), values...)
}

// Add increases a series.
func (r *Registry) Add(name string, delta float64, labelValues ...string) {
	r.update(name, labelValues, func(v float64) float64 { return v + delta })
}

// Set assigns a series.
func (r *Registry) Set(name string, value float64, labelValues ...string) {
	r.update(name, labelValues, func(float64) float64 { return value })
}

func escape(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, "\n", `\n`)
	return strings.ReplaceAll(value, `"`, `\"`)
}

// Render returns the text exposition in declaration order.
func (r *Registry) Render() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var b strings.Builder
	for _, name := range r.order {
		f := r.families[name]
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s %s\n", f.name, f.help, f.name, f.kind)
		keys := make([]string, 0, len(f.values))
		for k := range f.values {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			b.WriteString(f.name)
			if len(f.labels) > 0 {
				parts := make([]string, len(f.labels))
				for i, label := range f.labels {
					parts[i] = label + `="` + escape(f.keys[k][i]) + `"`
				}
				b.WriteString("{" + strings.Join(parts, ",") + "}")
			}
			b.WriteString(" " + strconv.FormatFloat(f.values[k], 'g', -1, 64) + "\n")
		}
	}
	return b.String()
}
