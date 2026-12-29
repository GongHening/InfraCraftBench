// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"net/http"
	"strconv"
	"time"

	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/metrics"
	"tidewater/meta/internal/state"
)

var allStates = []string{state.Replicated, state.Encoding, state.ECDurable, state.ReplicasReclaimed, state.Rehydrating}

type memberView struct {
	ID              string   `json:"id"`
	Role            string   `json:"role"`
	Reachable       bool     `json:"reachable"`
	SoftwareVersion string   `json:"software_version"`
	Features        []string `json:"features"`
	Replication     string   `json:"replication"`
}

type nodeView struct {
	ID    string `json:"id"`
	Rack  string `json:"rack"`
	State string `json:"state"`
}

func (h *Handler) migrationSetting() string {
	if h.core.Self.Features["ec_migrate"] {
		return "running"
	}
	return "paused"
}

func (h *Handler) clusterView(w http.ResponseWriter) {
	role, epoch, primary := h.core.Role()
	known := map[string]cluster.Member{}
	for _, m := range h.core.Members() {
		known[m.ID] = m
	}
	members := []memberView{}
	for _, n := range h.core.Inv.ByRole("meta") {
		if n.ID == h.core.Self.ID {
			continue
		}
		mv := memberView{ID: n.ID, Role: "standby", Replication: "unknown", Features: []string{}}
		if n.ID == primary {
			mv.Role = "primary"
		}
		if m, ok := known[n.ID]; ok {
			mv.Reachable = time.Since(m.LastSeen) < 5*time.Second
			mv.SoftwareVersion = m.SoftwareVersion
			mv.Features = m.Features
			if m.AppliedLSN >= h.core.Log.LastLSN() {
				mv.Replication = "in_sync"
			} else {
				mv.Replication = "lagging"
			}
		}
		members = append(members, mv)
	}
	nodes := []nodeView{}
	for _, n := range h.core.Inv.ByRole("chunk") {
		st := "up"
		if !h.core.NodeUp(n.ID) {
			st = "down"
		}
		nodes = append(nodes, nodeView{ID: n.ID, Rack: n.Rack, State: st})
	}
	cluster.WriteJSON(w, http.StatusOK, map[string]any{
		"cluster_id":       h.core.Inv.ClusterID,
		"self":             h.core.Self.ID,
		"role":             role,
		"meta_epoch":       u64(epoch),
		"primary":          primary,
		"software_version": cluster.SoftwareVersion,
		"features":         cluster.Features,
		"members":          members,
		"nodes":            nodes,
		"migration":        map[string]any{"state": h.migrationSetting(), "blocked_reason": nil},
	})
}

func (h *Handler) migrationStatus(w http.ResponseWriter) {
	if !h.core.IsPrimary() {
		h.core.WriteNotPrimary(w)
		return
	}
	counts := map[string]string{}
	logical := map[string]string{}
	totals := map[string]uint64{}
	sizes := map[string]uint64{}
	for _, obj := range h.core.State.Objects() {
		if obj.Live {
			totals[obj.State]++
			sizes[obj.State] += obj.Size
		}
	}
	for _, st := range allStates {
		counts[st] = u64(totals[st])
		logical[st] = u64(sizes[st])
	}
	cluster.WriteJSON(w, http.StatusOK, map[string]any{
		"state":                        h.migrationSetting(),
		"blocked_reason":               nil,
		"objects":                      counts,
		"logical_bytes":                logical,
		"migrated_logical_bytes_total": u64(sizes[state.ReplicasReclaimed]),
		"in_flight":                    totals[state.Encoding],
	})
}

type spaceRow struct {
	ID             string `json:"id"`
	ReplicaBytes   uint64 `json:"replica_bytes"`
	FragmentBytes  uint64 `json:"fragment_bytes"`
	PendingReclaim uint64 `json:"pending_reclaim_bytes"`
	GarbageBytes   uint64 `json:"garbage_bytes"`
	Quarantine     uint64 `json:"quarantine_bytes"`
	PhysicalBytes  uint64 `json:"physical_bytes"`
}

// spaceReport derives usage from the layouts. Fragments are fixed-size slots.
func (h *Handler) spaceReport() ([]*spaceRow, uint64) {
	rows := map[string]*spaceRow{}
	var order []*spaceRow
	for _, n := range h.core.Inv.ByRole("chunk") {
		row := &spaceRow{ID: n.ID}
		rows[n.ID] = row
		order = append(order, row)
	}
	var logical uint64
	for _, obj := range h.core.State.Objects() {
		if !obj.Live {
			continue
		}
		logical += obj.Size
		if obj.State != state.Replicated {
			// An object being encoded is stored twice until the replicas are released.
			logical += obj.Size
		}
		for _, ch := range obj.Chunks {
			for _, r := range ch.Replicas {
				if row := rows[r]; row != nil {
					row.ReplicaBytes += ch.Length
				}
			}
		}
		for _, st := range obj.Stripes {
			for _, node := range st.Nodes {
				if row := rows[node]; row != nil {
					row.FragmentBytes += state.ChunkSize
				}
			}
		}
	}
	for _, row := range order {
		row.PhysicalBytes = row.ReplicaBytes + row.FragmentBytes
	}
	return order, logical
}

func (h *Handler) space(w http.ResponseWriter) {
	if !h.core.IsPrimary() {
		h.core.WriteNotPrimary(w)
		return
	}
	rows, logical := h.spaceReport()
	var total spaceRow
	for _, row := range rows {
		total.ReplicaBytes += row.ReplicaBytes
		total.FragmentBytes += row.FragmentBytes
		total.PhysicalBytes += row.PhysicalBytes
	}
	cluster.WriteJSON(w, http.StatusOK, map[string]any{
		"unit":  "bytes",
		"nodes": rows,
		"totals": map[string]any{
			"replica_bytes": total.ReplicaBytes, "fragment_bytes": total.FragmentBytes,
			"pending_reclaim_bytes": 0, "garbage_bytes": 0, "quarantine_bytes": 0,
			"physical_bytes": total.PhysicalBytes, "logical_bytes": logical,
		},
	})
}

func (h *Handler) layouts(w http.ResponseWriter, r *http.Request) {
	if !h.core.IsPrimary() {
		h.core.WriteNotPrimary(w)
		return
	}
	var after uint64
	if raw := r.URL.Query().Get("after"); raw != "" {
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			h.fail(w, invalid("after must be an object id"))
			return
		}
		after = v
	}
	limit := 500
	if raw := r.URL.Query().Get("limit"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > 1000 {
			h.fail(w, invalid("limit must be 1..1000"))
			return
		}
		limit = v
	}
	out := []AdminView{}
	var next any
	for _, obj := range h.core.State.Objects() {
		if obj.ID <= after {
			continue
		}
		if len(out) == limit {
			next = u64(out[len(out)-1].ObjectID)
			break
		}
		out = append(out, h.adminView(obj))
	}
	cluster.WriteJSON(w, http.StatusOK, map[string]any{"objects": out, "next": next})
}

func (h *Handler) metrics(w http.ResponseWriter) {
	reg := h.core.Metrics
	role, epoch, _ := h.core.Role()
	primary := 0.0
	if role == "primary" {
		primary = 1
	}
	reg.Set("tidemeta_primary", "1 when this member is primary", "", primary)
	reg.Set("tidemeta_epoch", "Highest metadata epoch known to this member", "", float64(epoch))
	reg.Set("tidemeta_wal_lsn", "Last durable WAL LSN", "", float64(h.core.Log.LastLSN()))
	reg.Clear("tidewater_objects")
	counts := map[string]float64{}
	for _, obj := range h.core.State.Objects() {
		if obj.Live {
			counts[obj.State]++
		}
	}
	for _, st := range allStates {
		reg.Set("tidewater_objects", "Live objects by layout state", metrics.Labels("state", st), counts[st])
	}
	rows, logical := h.spaceReport()
	reg.Set("tidewater_logical_bytes", "Logical bytes stored", "", float64(logical))
	for _, row := range rows {
		reg.Set("tidewater_node_bytes", "Bytes placed on a chunk node", metrics.Labels("node_id", row.ID), float64(row.PhysicalBytes))
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_ = reg.Write(w)
}
