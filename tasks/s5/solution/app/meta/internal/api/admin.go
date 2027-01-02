// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"time"

	"tidewater/meta/internal/chunkclient"
	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/metrics"
	"tidewater/meta/internal/migrate"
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
	setting, _ := h.core.State.Migration()
	return setting
}

func (h *Handler) clusterView(w http.ResponseWriter) {
	role, epoch, primary := h.core.Role()
	applied := h.core.State.Applied() // before the progress of the standby, which precedes it
	members := []memberView{}
	for _, n := range h.core.Inv.ByRole("meta") {
		if n.ID == h.core.Self.ID {
			continue
		}
		m := h.core.Member(n.ID)
		mv := memberView{ID: n.ID, Role: "standby", Reachable: time.Since(m.LastSeen) < 5*time.Second,
			SoftwareVersion: m.SoftwareVersion, Features: append([]string{}, m.Features...), Replication: "unknown"}
		if n.ID == primary {
			mv.Role = "primary"
		}
		if role == "primary" {
			mv.Replication = h.replication(m, applied)
		}
		members = append(members, mv)
	}
	nodes := []nodeView{}
	for _, n := range h.core.Inv.ByRole("chunk") {
		st := "up"
		if h.core.NodeLost(n.ID) {
			st = "lost"
		} else if !h.core.NodeUp(n.ID) {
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
		"migration":        map[string]any{"state": h.migrationSetting(), "blocked_reason": migrate.BlockedReason(h.core)},
	})
}

// replication tells whether the standby can take over at once. That needs the record of the
// witness, not only the latest log entry.
func (h *Handler) replication(standby cluster.Member, applied uint64) string {
	seen := !standby.LastSeen.IsZero()
	switch {
	case seen && !cluster.SupportsEC(standby.Features):
		return "incompatible"
	case h.core.Standby() != cluster.StandbyInSync:
		return "out_of_sync" // also while it is open whether the witness readmitted it
	case !seen:
		return "unknown"
	case standby.AppliedLSN < applied:
		return "lagging"
	}
	return "in_sync"
}

func (h *Handler) migrationStatus() map[string]any {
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
	setting, migrated := h.core.State.Migration()
	return map[string]any{
		"state":                        setting,
		"blocked_reason":               migrate.BlockedReason(h.core),
		"objects":                      counts,
		"logical_bytes":                logical,
		"migrated_logical_bytes_total": u64(migrated),
		"in_flight":                    totals[state.Encoding],
	}
}

type spaceRow struct {
	ID             string `json:"id,omitempty"`
	ReplicaBytes   uint64 `json:"replica_bytes,string"`
	FragmentBytes  uint64 `json:"fragment_bytes,string"`
	PendingReclaim uint64 `json:"pending_reclaim_bytes,string"`
	GarbageBytes   uint64 `json:"garbage_bytes,string"`
	Quarantine     uint64 `json:"quarantine_bytes,string"`
	PhysicalBytes  uint64 `json:"physical_bytes,string"`
}

func (row *spaceRow) account(node string, container chunkclient.StoredContainer, obj *state.Object) {
	if obj == nil || container.Kind == 0 {
		row.GarbageBytes += container.Bytes
		return
	}
	if !obj.Live {
		row.PendingReclaim += container.Bytes
		return
	}
	switch container.Kind {
	case chunkclient.KindReplica:
		index := int(container.ChunkIndex)
		if index < len(obj.Chunks) {
			chunk := obj.Chunks[index]
			if container.Bytes == chunk.Length && container.CRC32C == chunk.CRC32C {
				if slices.Contains(chunk.Replicas, node) {
					row.ReplicaBytes += container.Bytes
					return
				}
				if index < len(obj.RestoreReplicas) && slices.Contains(obj.RestoreReplicas[index], node) {
					row.PendingReclaim += container.Bytes
					return
				}
				if index < len(obj.RetiredReplicas) && slices.Contains(obj.RetiredReplicas[index], node) {
					row.PendingReclaim += container.Bytes
					return
				}
			}
		}
	case chunkclient.KindFragment:
		for _, stripe := range obj.Stripes {
			if stripe.Index != container.StripeIndex || stripe.Generation != container.Generation {
				continue
			}
			position := int(container.FragIndex)
			if position >= len(stripe.Nodes) || stripe.Nodes[position] != node {
				break
			}
			chunkIndex := 6 * int(stripe.Index)
			if position < 6 {
				chunkIndex += position
			}
			if chunkIndex < len(obj.Chunks) {
				chunk := obj.Chunks[chunkIndex]
				if container.Bytes == chunk.Length && (position >= 6 || container.CRC32C == chunk.CRC32C) {
					row.FragmentBytes += container.Bytes
					return
				}
			}
			break
		}
		for _, stripe := range obj.RetiredStripes {
			if stripe.Index == container.StripeIndex && stripe.Generation == container.Generation &&
				int(container.FragIndex) < len(stripe.Nodes) && stripe.Nodes[container.FragIndex] == node {
				row.PendingReclaim += container.Bytes
				return
			}
		}
	}
	row.GarbageBytes += container.Bytes
}

func (h *Handler) spaceReport(ctx context.Context) ([]spaceRow, uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	nodes := h.core.Inv.ByRole("chunk")
	type observation struct {
		index int
		data  chunkclient.StorageInventory
		err   error
	}
	results := make(chan observation, len(nodes))
	for i, node := range nodes {
		go func(i int, id string) {
			data, err := h.core.Chunks.StorageInventory(ctx, id)
			results <- observation{i, data, err}
		}(i, node.ID)
	}
	objects := map[uint64]*state.Object{}
	var logical uint64
	for _, obj := range h.core.State.Objects() {
		objects[obj.ID] = obj
		if obj.Live {
			logical += obj.Size
		}
	}
	rows := make([]spaceRow, len(nodes))
	for range nodes {
		result := <-results
		node := nodes[result.index].ID
		if result.err != nil {
			if h.core.NodeLost(node) {
				rows[result.index] = spaceRow{ID: node}
				continue
			}
			return nil, 0, fmt.Errorf("observe storage on %s: %w", node, result.err)
		}
		row := spaceRow{ID: node, Quarantine: result.data.Quarantine}
		for _, container := range result.data.Containers {
			row.account(node, container, objects[container.ObjectID])
		}
		row.PhysicalBytes = row.ReplicaBytes + row.FragmentBytes + row.PendingReclaim + row.GarbageBytes + row.Quarantine
		rows[result.index] = row
	}
	return rows, logical, nil
}

func (h *Handler) space(w http.ResponseWriter, r *http.Request) {
	h.answer(w, http.StatusOK, func() (any, error) {
		rows, logical, err := h.spaceReport(r.Context())
		if err != nil {
			return nil, &cluster.APIError{Status: http.StatusServiceUnavailable, Code: "UNAVAILABLE", Message: err.Error(), Retryable: true, Definite: true}
		}
		var total spaceRow
		for _, row := range rows {
			total.ReplicaBytes += row.ReplicaBytes
			total.FragmentBytes += row.FragmentBytes
			total.PendingReclaim += row.PendingReclaim
			total.GarbageBytes += row.GarbageBytes
			total.Quarantine += row.Quarantine
			total.PhysicalBytes += row.PhysicalBytes
		}
		h.updateSpaceMetrics(rows)
		return map[string]any{
			"unit": "bytes", "nodes": rows,
			"totals": struct {
				spaceRow
				Logical uint64 `json:"logical_bytes,string"`
			}{total, logical},
		}, nil
	})
}

func (h *Handler) layouts(w http.ResponseWriter, r *http.Request) {
	h.answer(w, http.StatusOK, func() (any, error) {
		var after uint64
		if raw := r.URL.Query().Get("after"); raw != "" {
			v, err := strconv.ParseUint(raw, 10, 64)
			if err != nil {
				return nil, invalid("after must be an object id")
			}
			after = v
		}
		limit := 500
		if raw := r.URL.Query().Get("limit"); raw != "" {
			v, err := strconv.Atoi(raw)
			if err != nil || v < 1 || v > 1000 {
				return nil, invalid("limit must be 1..1000")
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
		return map[string]any{"objects": out, "next": next}, nil
	})
}

func (h *Handler) updateSpaceMetrics(rows []spaceRow) {
	reg := h.core.Metrics
	for _, row := range rows {
		for category, value := range map[string]uint64{
			"replica": row.ReplicaBytes, "fragment": row.FragmentBytes,
			"pending_reclaim": row.PendingReclaim, "garbage": row.GarbageBytes, "quarantine": row.Quarantine,
		} {
			reg.Set("tidewater_space_bytes", "Payload bytes observed on a chunk node",
				metrics.Labels("node", row.ID, "category", category), float64(value))
		}
	}
}

func (h *Handler) metrics(w http.ResponseWriter, r *http.Request) {
	reg := h.core.Metrics
	role, epoch, _ := h.core.Role()
	primary := 0.0
	if role == "primary" {
		primary = 1
	}
	reg.Set("tidewater_meta_is_primary", "1 when this member is primary", "", primary)
	reg.Set("tidewater_meta_epoch", "Highest metadata epoch known to this member", "", float64(epoch))
	reg.Set("tidemeta_wal_lsn", "Last durable WAL LSN", "", float64(h.core.Log.LastLSN()))
	counts := map[string]float64{}
	sizes := map[string]uint64{}
	var logical uint64
	for _, obj := range h.core.State.Objects() {
		if obj.Live {
			counts[obj.State]++
			sizes[obj.State] += obj.Size
			logical += obj.Size
		}
	}
	for _, st := range allStates {
		reg.Set("tidewater_migration_objects", "Live objects by layout state", metrics.Labels("state", st), counts[st])
		reg.Set("tidewater_migration_logical_bytes", "Live logical bytes by layout state", metrics.Labels("state", st), float64(sizes[st]))
	}
	reg.Set("tidewater_logical_bytes", "Logical bytes stored", "", float64(logical))
	_, migrated := h.core.State.Migration()
	reg.Add("tidewater_migrated_logical_bytes_total", "Logical bytes migrated", "", 0)
	reg.Add("tidewater_migration_transitions_total", "Committed state transitions", metrics.Labels("from", state.Replicated, "to", state.Encoding), 0)
	reg.Set("tidewater_durability_at_risk_chunks", "Live chunks below target redundancy", "", float64(h.core.AtRisk.Load()))
	reg.Set("tidewater_repair_pending_chunks", "Chunks in active repair", "", float64(h.core.PendingRepair.Load()))
	h.metricMu.Lock()
	if migrated >= h.lastMigrated {
		reg.Add("tidewater_migrated_logical_bytes_total", "Logical bytes migrated", "", float64(migrated-h.lastMigrated))
		h.lastMigrated = migrated
	}
	h.metricMu.Unlock()
	if primary != 0 {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if rows, _, err := h.spaceReport(ctx); err == nil {
			h.updateSpaceMetrics(rows)
		}
	}

	for _, node := range h.core.Inv.ByRole("chunk") {
		reg.Set("tidewater_node_bytes", "Bytes placed on a chunk node", metrics.Labels("node_id", node.ID), float64(h.core.UsedBytes(node.ID)))
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_ = reg.Write(w)
}

func (h *Handler) rollback(w http.ResponseWriter, r *http.Request, rawID string) {
	id, err := strconv.ParseUint(rawID, 10, 64)
	if err != nil {
		h.fail(w, invalid("bad object id"))
		return
	}
	var request struct{}
	if err := decode(r, &request); err != nil {
		h.fail(w, err)
		return
	}
	// This does not wait for a running encoding, which then ends without a commit.
	var next string
	_, err = h.core.Mutate(state.RecLayoutSet, func() (any, error) {
		obj, exists := h.core.State.Object(id)
		if !exists || !obj.Live {
			return nil, &cluster.APIError{Status: 404, Code: "OBJECT_GONE", Message: "unknown live object", Definite: true}
		}
		change := state.LayoutSet{ObjectID: id, AtMS: time.Now().UnixMilli(), HoldForRollback: true}
		switch obj.State {
		case state.Encoding, state.ECDurable:
			change.State = state.Replicated
			change.Stripes = []state.StripeSet{}
		case state.ReplicasReclaimed:
			change.State = state.Rehydrating
		case state.Rehydrating:
			next = obj.State
			return nil, errAlreadyDone
		default:
			return nil, &cluster.APIError{Status: 409, Code: "INVALID_STATE", Message: "object is already replicated", Definite: true}
		}
		next = change.State
		return change, nil
	})
	if err != nil && !errors.Is(err, errAlreadyDone) {
		h.fail(w, err)
		return
	}
	cluster.WriteJSON(w, http.StatusAccepted, map[string]string{"object_id": u64(id), "state": next})
}
