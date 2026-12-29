// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// Metrics are the dashboard counters inherited from v0.5.
type Metrics struct {
	mu             sync.Mutex
	ops            map[string]uint64
	errs           map[string]uint64
	latSumMs       map[string]float64
	latCount       map[string]uint64
	sessionsOpened uint64
	sessionsClosed uint64
}

// NewMetrics creates empty metrics.
func NewMetrics() *Metrics {
	return &Metrics{ops: map[string]uint64{}, errs: map[string]uint64{}, latSumMs: map[string]float64{}, latCount: map[string]uint64{}}
}

func (m *Metrics) observe(op string, st Status, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ops[op]++
	if st != StOK {
		m.errs[st.Name()]++
	}
	m.latSumMs[op] += float64(d.Microseconds()) / 1000.0
	m.latCount[op]++
	if st == StOK && op == "session_open" {
		m.sessionsOpened++
	}
	if st == StOK && op == "session_close" {
		m.sessionsClosed++
	}
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// Text renders the metrics in Prometheus text format.
func (m *Metrics) Text(extra map[string]uint64) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var b strings.Builder
	b.WriteString("# TYPE lattice_meta_ops counter\n")
	for _, op := range sortedKeys(m.ops) {
		fmt.Fprintf(&b, "lattice_meta_ops{op=%q} %d\n", op, m.ops[op])
	}
	b.WriteString("# TYPE lattice_meta_errors counter\n")
	for _, code := range sortedKeys(m.errs) {
		fmt.Fprintf(&b, "lattice_meta_errors{code=%q} %d\n", code, m.errs[code])
	}
	b.WriteString("# TYPE lattice_meta_latency_ms summary\n")
	for _, op := range sortedKeys(m.latCount) {
		fmt.Fprintf(&b, "lattice_meta_latency_ms_sum{op=%q} %.3f\n", op, m.latSumMs[op])
		fmt.Fprintf(&b, "lattice_meta_latency_ms_count{op=%q} %d\n", op, m.latCount[op])
	}
	b.WriteString("# TYPE lattice_meta_sessions gauge\n")
	fmt.Fprintf(&b, "lattice_meta_sessions %d\n", int64(m.sessionsOpened)-int64(m.sessionsClosed))
	for _, name := range sortedKeys(extra) {
		fmt.Fprintf(&b, "# TYPE %s counter\n%s %d\n", name, name, extra[name])
	}
	return b.String()
}
