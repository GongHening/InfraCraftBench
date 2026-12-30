// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package server

import (
	"fmt"
	"io"
	"sort"
	"sync/atomic"
	"time"

	"kvref/internal/proto"
)

// Histogram buckets in seconds (upper bounds), shared by all histograms.
var buckets = []float64{0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05,
	0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type histogram struct {
	counts []atomic.Uint64 // len(buckets)+1, last is +Inf
	sumNs  atomic.Uint64
}

func newHistogram() *histogram { return &histogram{counts: make([]atomic.Uint64, len(buckets)+1)} }

func (h *histogram) observe(d time.Duration) {
	s := d.Seconds()
	i := 0
	for i < len(buckets) && s > buckets[i] {
		i++
	}
	h.counts[i].Add(1)
	h.sumNs.Add(uint64(d))
}

func (h *histogram) write(w io.Writer, name, labels string) {
	var cum uint64
	sep := ""
	if labels != "" {
		sep = ","
	}
	for i, b := range buckets {
		cum += h.counts[i].Load()
		fmt.Fprintf(w, "%s_bucket{%s%sle=\"%g\"} %d\n", name, labels, sep, b, cum)
	}
	cum += h.counts[len(buckets)].Load()
	fmt.Fprintf(w, "%s_bucket{%s%sle=\"+Inf\"} %d\n", name, labels, sep, cum)
	lb := ""
	if labels != "" {
		lb = "{" + labels + "}"
	}
	fmt.Fprintf(w, "%s_sum%s %g\n", name, lb, float64(h.sumNs.Load())/1e9)
	fmt.Fprintf(w, "%s_count%s %d\n", name, lb, cum)
}

// Metrics holds every exported series; names come from the variant params.
type Metrics struct {
	prefix, labelOp, labelCode string
	requests                   [proto.NumOps + 1][proto.NumStatuses]atomic.Uint64
	duration                   [proto.NumOps + 1]*histogram
	connections                atomic.Int64
	walFsync                   *histogram
	snapshots                  atomic.Uint64
	depth                      int
	labelPeer                  string
	cluster                    func() map[string]ClusterGauges // replicated tasks
}

// ClusterGauges describes one shard or the control group.
type ClusterGauges struct {
	IsLeader      bool
	LeaderChanges uint64
	Lag           map[string]uint64 // on the leader: entries each other member has not acknowledged
}

// SetCluster publishes replication metrics keyed by shard ID.
func (m *Metrics) SetCluster(labelPeer string, f func() map[string]ClusterGauges) {
	m.labelPeer, m.cluster = labelPeer, f
}

func NewMetrics(prefix, labelOp, labelCode string, depth int) *Metrics {
	m := &Metrics{prefix: prefix, labelOp: labelOp, labelCode: labelCode, depth: depth, walFsync: newHistogram()}
	for i := range m.duration {
		m.duration[i] = newHistogram()
	}
	return m
}

func (m *Metrics) Response(op, status int, d time.Duration) {
	m.requests[op][status].Add(1)
	m.duration[op].observe(d)
}

func (m *Metrics) ObserveFsync(d time.Duration) { m.walFsync.observe(d) }
func (m *Metrics) SnapshotDone()                { m.snapshots.Add(1) }

// Write renders the Prometheus text format. Gauges come from the caller so
// that they are read under the engine lock at scrape time.
func (m *Metrics) Write(w io.Writer, schema *proto.Schema, keys, used int64) {
	p := m.prefix
	fmt.Fprintf(w, "# HELP %srequests_total KVP responses sent, by operation and status name.\n", p)
	fmt.Fprintf(w, "# TYPE %srequests_total counter\n", p)
	for op := 0; op <= proto.NumOps; op++ {
		for st := 0; st < proto.NumStatuses; st++ {
			if !schema.HasStatus[st] {
				continue
			}
			v := m.requests[op][st].Load()
			if v == 0 && !(st == proto.StOK && op < proto.NumOps) {
				continue // keep the output small; every op has at least its OK series
			}
			fmt.Fprintf(w, "%srequests_total{%s=%q,%s=%q} %d\n", p, m.labelOp, proto.OpNames[op],
				m.labelCode, proto.StatusNames[st], v)
		}
	}
	fmt.Fprintf(w, "# HELP %srequest_duration_seconds Time from request received to response handed to the socket.\n", p)
	fmt.Fprintf(w, "# TYPE %srequest_duration_seconds histogram\n", p)
	for op := 0; op <= proto.NumOps; op++ {
		if op == proto.OpUnknown && sumRow(&m.requests[op]) == 0 {
			continue
		}
		m.duration[op].write(w, p+"request_duration_seconds", fmt.Sprintf("%s=%q", m.labelOp, proto.OpNames[op]))
	}
	gauge := func(name, help string, v int64) {
		fmt.Fprintf(w, "# HELP %s%s %s\n# TYPE %s%s gauge\n%s%s %d\n", p, name, help, p, name, p, name, v)
	}
	gauge("keys", "Live keys.", keys)
	gauge("bytes", "Used bytes as defined in kvp.md 1.7.", used)
	gauge("connections", "Open KVP connections.", m.connections.Load())
	if m.depth >= 3 {
		fmt.Fprintf(w, "# HELP %swal_fsync_duration_seconds Duration of WAL fsyncs.\n# TYPE %swal_fsync_duration_seconds histogram\n", p, p)
		m.walFsync.write(w, p+"wal_fsync_duration_seconds", "")
		fmt.Fprintf(w, "# HELP %ssnapshots_total Snapshots completely persisted.\n# TYPE %ssnapshots_total counter\n%ssnapshots_total %d\n",
			p, p, p, m.snapshots.Load())
	}
	if m.depth >= 4 && m.cluster != nil {
		groups := m.cluster()
		shards := make([]string, 0, len(groups))
		for id := range groups {
			shards = append(shards, id)
		}
		sort.Strings(shards)
		fmt.Fprintf(w, "# HELP %scluster_leader_changes_total Leader changes this node has observed.\n"+
			"# TYPE %scluster_leader_changes_total counter\n", p, p)
		for _, id := range shards {
			fmt.Fprintf(w, "%scluster_leader_changes_total{shard=%q} %d\n", p, id, groups[id].LeaderChanges)
		}
		fmt.Fprintf(w, "# HELP %scluster_is_leader 1 on the leader, 0 elsewhere.\n"+
			"# TYPE %scluster_is_leader gauge\n", p, p)
		for _, id := range shards {
			leader := 0
			if groups[id].IsLeader {
				leader = 1
			}
			fmt.Fprintf(w, "%scluster_is_leader{shard=%q} %d\n", p, id, leader)
		}
		fmt.Fprintf(w, "# HELP %sreplication_lag_entries Replicated commands a member has not acknowledged (leader only).\n"+
			"# TYPE %sreplication_lag_entries gauge\n", p, p)
		for _, id := range shards {
			lag := groups[id].Lag
			peers := make([]string, 0, len(lag))
			for peer := range lag {
				peers = append(peers, peer)
			}
			sort.Strings(peers)
			for _, peer := range peers {
				fmt.Fprintf(w, "%sreplication_lag_entries{%s=%q,shard=%q} %d\n", p, m.labelPeer, peer, id, lag[peer])
			}
		}
	}
}

func sumRow(r *[proto.NumStatuses]atomic.Uint64) uint64 {
	var s uint64
	for i := range r {
		s += r[i].Load()
	}
	return s
}
