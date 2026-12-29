// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Package metrics is a very small Prometheus text-format registry. It predates
// the switch to client libraries that never happened; keep it dependency free.
package metrics

import (
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
)

type series struct {
	labels map[string]string
	value  float64
}

type family struct {
	help   string
	kind   string
	series map[string]*series
}

// Registry holds counters and gauges keyed by name and label set.
type Registry struct {
	mu       sync.Mutex
	families map[string]*family
}

func NewRegistry() *Registry {
	return &Registry{families: map[string]*family{}}
}

func labelKey(labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+labels[k])
	}
	return strings.Join(parts, ",")
}

func (r *Registry) get(name, help, kind string, labels map[string]string) *series {
	f, ok := r.families[name]
	if !ok {
		f = &family{help: help, kind: kind, series: map[string]*series{}}
		r.families[name] = f
	}
	key := labelKey(labels)
	s, ok := f.series[key]
	if !ok {
		copied := make(map[string]string, len(labels))
		for k, v := range labels {
			copied[k] = v
		}
		s = &series{labels: copied}
		f.series[key] = s
	}
	return s
}

// Add increments a counter.
func (r *Registry) Add(name, help string, labels map[string]string, delta float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.get(name, help, "counter", labels).value += delta
}

// Set stores a gauge value.
func (r *Registry) Set(name, help string, labels map[string]string, value float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.get(name, help, "gauge", labels).value = value
}

func escape(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	return strings.ReplaceAll(v, `"`, `\"`)
}

// WriteText writes every family in the text exposition format.
func (r *Registry) WriteText(w io.Writer) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	names := make([]string, 0, len(r.families))
	for name := range r.families {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		f := r.families[name]
		if _, err := fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, f.help, name, f.kind); err != nil {
			return err
		}
		keys := make([]string, 0, len(f.series))
		for k := range f.series {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			s := f.series[k]
			labelNames := make([]string, 0, len(s.labels))
			for ln := range s.labels {
				labelNames = append(labelNames, ln)
			}
			sort.Strings(labelNames)
			parts := make([]string, 0, len(labelNames))
			for _, ln := range labelNames {
				parts = append(parts, fmt.Sprintf(`%s="%s"`, ln, escape(s.labels[ln])))
			}
			rendered := name
			if len(parts) > 0 {
				rendered += "{" + strings.Join(parts, ",") + "}"
			}
			if _, err := fmt.Fprintf(w, "%s %s\n", rendered, strconv.FormatFloat(s.value, 'g', -1, 64)); err != nil {
				return err
			}
		}
	}
	return nil
}
