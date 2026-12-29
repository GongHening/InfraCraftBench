// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

var requestOps = []string{"mkdir", "create", "unlink", "rmdir", "rename", "link", "lookup", "getattr", "readdir", "open", "close", "commit", "stage", "clone", "publish"}
var durationBounds = [...]float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type requestMetrics struct {
	codes   map[string]uint64
	buckets [len(durationBounds)]uint64
	sum     float64
	count   uint64
}

type Metrics struct {
	mu           sync.Mutex
	requests     map[string]*requestMetrics
	transactions [2][2]uint64
	recovered    uint64
}

func NewMetrics() *Metrics {
	m := &Metrics{requests: make(map[string]*requestMetrics)}
	for _, op := range requestOps {
		m.requests[op] = &requestMetrics{codes: map[string]uint64{"OK": 0}}
	}
	return m
}

func errnoName(st Status) string {
	switch st {
	case StOK:
		return "OK"
	case StNoEnt:
		return "ENOENT"
	case StExists:
		return "EEXIST"
	case StNotDir:
		return "ENOTDIR"
	case StIsDir:
		return "EISDIR"
	case StInval, StLoop:
		return "EINVAL"
	case StNotEmpty:
		return "ENOTEMPTY"
	case StBusy:
		return "EBUSY"
	case StStale, StNoSession:
		return "ESTALE"
	case StRetry, StConflict:
		return "ETIMEDOUT"
	case StNameTooLong:
		return "ENAMETOOLONG"
	case StPerm:
		return "EPERM"
	case StNoSpace:
		return "ENOSPC"
	default:
		return "EIO"
	}
}

func (m *Metrics) observe(op string, st Status, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	stats := m.requests[op]
	if stats == nil {
		return
	}
	stats.codes[errnoName(st)]++
	duration := d.Seconds()
	stats.sum += duration
	stats.count++
	for i, bound := range durationBounds {
		if duration <= bound {
			stats.buckets[i]++
		}
	}
}

func (m *Metrics) observeTxn(shards int, committed, recovered bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if recovered {
		m.recovered++
		return
	}
	scope, outcome := 0, 0
	if shards > 1 {
		scope = 1
	}
	if committed {
		outcome = 1
	}
	m.transactions[scope][outcome]++
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func (m *Metrics) Text(sessions int, extra map[string]uint64) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var b strings.Builder
	b.WriteString("# TYPE lattice_meta_requests_total counter\n")
	for _, op := range requestOps {
		for _, code := range sortedKeys(m.requests[op].codes) {
			fmt.Fprintf(&b, "lattice_meta_requests_total{op=%q,code=%q} %d\n", op, code, m.requests[op].codes[code])
		}
	}
	b.WriteString("# TYPE lattice_meta_request_duration_seconds histogram\n")
	for _, op := range requestOps {
		stats := m.requests[op]
		for i, bound := range durationBounds {
			fmt.Fprintf(&b, "lattice_meta_request_duration_seconds_bucket{op=%q,le=\"%g\"} %d\n", op, bound, stats.buckets[i])
		}
		fmt.Fprintf(&b, "lattice_meta_request_duration_seconds_bucket{op=%q,le=\"+Inf\"} %d\n", op, stats.count)
		fmt.Fprintf(&b, "lattice_meta_request_duration_seconds_sum{op=%q} %g\n", op, stats.sum)
		fmt.Fprintf(&b, "lattice_meta_request_duration_seconds_count{op=%q} %d\n", op, stats.count)
	}
	b.WriteString("# TYPE lattice_txn_total counter\n")
	for scope, name := range []string{"single", "multi"} {
		for outcome, result := range []string{"aborted", "committed"} {
			fmt.Fprintf(&b, "lattice_txn_total{scope=%q,outcome=%q} %d\n", name, result, m.transactions[scope][outcome])
		}
	}
	b.WriteString("# TYPE lattice_txn_recovered_total counter\n")
	b.WriteString("lattice_txn_recovered_total{outcome=\"aborted\"} 0\n")
	fmt.Fprintf(&b, "lattice_txn_recovered_total{outcome=\"committed\"} %d\n", m.recovered)
	fmt.Fprintf(&b, "# TYPE lattice_sessions_active gauge\nlattice_sessions_active %d\n", sessions)
	for _, name := range sortedKeys(extra) {
		fmt.Fprintf(&b, "# TYPE %s counter\n%s %d\n", name, name, extra[name])
	}
	return b.String()
}
