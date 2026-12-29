// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package metrics is a small Prometheus text-format registry.
package metrics

import (
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
)

type family struct {
	name, help, kind string
	values           map[string]float64
}

// Registry holds counters and gauges keyed by rendered label sets.
type Registry struct {
	mu       sync.Mutex
	families map[string]*family
	order    []string
}

// New returns an empty registry.
func New() *Registry {
	return &Registry{families: map[string]*family{}}
}

func (r *Registry) declare(name, help, kind string) *family {
	f, ok := r.families[name]
	if !ok {
		f = &family{name: name, help: help, kind: kind, values: map[string]float64{}}
		r.families[name] = f
		r.order = append(r.order, name)
	}
	return f
}

// Labels renders label pairs ("k1", "v1", "k2", "v2", ...) in the given order.
func Labels(pairs ...string) string {
	if len(pairs) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteByte('{')
	for i := 0; i+1 < len(pairs); i += 2 {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(pairs[i])
		b.WriteString(`="`)
		v := strings.ReplaceAll(pairs[i+1], `\`, `\\`)
		b.WriteString(strings.ReplaceAll(v, `"`, `\"`))
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

// Add increments a counter.
func (r *Registry) Add(name, help, labels string, delta float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.declare(name, help, "counter").values[labels] += delta
}

// Set stores a gauge value.
func (r *Registry) Set(name, help, labels string, value float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.declare(name, help, "gauge").values[labels] = value
}

// Clear drops every series of a gauge family before it is recomputed.
func (r *Registry) Clear(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if f, ok := r.families[name]; ok {
		f.values = map[string]float64{}
	}
}

// Write renders every family in declaration order.
func (r *Registry) Write(w io.Writer) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, name := range r.order {
		f := r.families[name]
		if _, err := fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", f.name, f.help, f.name, f.kind); err != nil {
			return err
		}
		keys := make([]string, 0, len(f.values))
		for k := range f.values {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if _, err := fmt.Fprintf(w, "%s%s %s\n", f.name, k, strconv.FormatFloat(f.values[k], 'f', -1, 64)); err != nil {
				return err
			}
		}
	}
	return nil
}
