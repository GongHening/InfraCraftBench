// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package repair restores missing or corrupt locations of the current layout.
package repair

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"

	"tidewater/meta/internal/chunkclient"
	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/placement"
	"tidewater/meta/internal/state"
)

type Monitor struct {
	core            *cluster.Core
	racksReadySince time.Time
}

func New(core *cluster.Core) *Monitor {
	return &Monitor{core: core}
}

func (m *Monitor) Run() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		if m.core.IsPrimary() {
			m.scan()
		} else {
			m.racksReadySince = time.Time{}
		}
	}
}

func (m *Monitor) scan() {
	_, epoch, _ := m.core.Role()
	type report struct {
		node   string
		damage []chunkclient.Corruption
	}
	nodes := m.core.Inv.ByRole("chunk")
	results := make(chan report, len(nodes))
	ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	lost := map[string]bool{}
	upRacks := map[string]bool{}
	for _, node := range nodes {
		if !m.core.NodeUp(node.ID) {
			lost[node.ID] = m.core.NodeLost(node.ID)
			continue
		}
		upRacks[node.Rack] = true
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			damage, err := m.core.Chunks.Corruptions(ctx, id)
			if err == nil {
				results <- report{node: id, damage: damage}
			}
		}(node.ID)
	}
	wg.Wait()
	close(results)
	var affected uint64
	missing := map[string]bool{}
	objects := m.core.State.Objects()
	for _, obj := range objects {
		if !obj.Live {
			continue
		}
		for _, chunk := range obj.Chunks {
			chunkAffected := false
			for _, node := range chunk.Replicas {
				if repairNow, down := lost[node]; down {
					chunkAffected = true
					missing[node] = true
					if repairNow && obj.State == state.Replicated {
						m.repairReplica(obj.ID, chunk.Index, node, false, epoch)
					}
				}
			}
			if chunkAffected {
				affected++
			}
		}
		if obj.State != state.ReplicasReclaimed && obj.State != state.Rehydrating {
			continue
		}
		for _, stripe := range obj.Stripes {
			stripeAffected := false
			for pos, node := range stripe.Nodes {
				if repairNow, down := lost[node]; down {
					stripeAffected = true
					missing[node] = true
					if repairNow && obj.State == state.ReplicasReclaimed {
						m.repairFragment(obj.ID, stripe.Index, stripe.Generation, pos, node, false, epoch)
					}
				}
			}
			if stripeAffected {
				affected += uint64(min(6, len(obj.Chunks)-int(stripe.Index)*6))
			}
		}
	}
	for report := range results {
		for _, damage := range report.damage {
			m.repairDamage(report.node, damage, epoch)
		}
	}
	m.core.AtRisk.Store(affected)
	m.updateRisk(affected, missing, epoch, time.Now())
	if m.readyToMove(len(upRacks), time.Now()) && m.core.MigrationBlock() == nil {
		for _, obj := range objects {
			m.rebalance(obj, epoch)
		}
	}
}

// Keep stable placements through the post-partition grace period. A new
// outage or loss of leadership starts a fresh observation window.
func (m *Monitor) readyToMove(upRacks int, now time.Time) bool {
	if upRacks < 3 {
		m.racksReadySince = time.Time{}
		return false
	}
	if m.racksReadySince.IsZero() {
		m.racksReadySince = now
	}
	return now.Sub(m.racksReadySince) >= time.Minute
}

// nextMove returns at most one move for an object. Each remaining chunk
// is reconsidered after the previous move's retired copy is reclaimed.
func (m *Monitor) nextMove(obj *state.Object) *state.ReplicaMove {
	for _, chunk := range obj.Chunks {
		if len(chunk.Replicas) != 3 || obj.PendingMove != nil && obj.PendingMove.Index != chunk.Index {
			continue
		}
		racks := map[string]bool{}
		duplicate := -1
		for pos, id := range chunk.Replicas {
			node, ok := m.core.Inv.Node(id)
			if !ok || !m.core.NodeUp(id) {
				duplicate = -1
				break
			}
			if racks[node.Rack] {
				duplicate = pos
			}
			racks[node.Rack] = true
		}
		if duplicate < 0 || len(racks) != 2 {
			continue
		}
		// Retry the logged destination, including after a lost reply or
		// restart. Only permanent loss permits choosing a different one.
		if move := obj.PendingMove; move != nil && !m.core.NodeLost(move.Target) {
			if !m.core.NodeUp(move.Target) {
				return nil
			}
			return move
		}
		for _, node := range placement.FromInventory(m.core.Inv, m.core.NodeUp, m.core.UsedBytes) {
			if !racks[node.Rack] {
				return &state.ReplicaMove{Index: chunk.Index, Position: duplicate, Target: node.ID}
			}
		}
	}
	return nil
}

func (m *Monitor) rebalance(obj *state.Object, epoch uint64) {
	if !obj.Live || obj.State != state.Replicated || obj.ReplicaReclaimLSN != 0 {
		return
	}
	move := m.nextMove(obj)
	if move == nil {
		return
	}
	release := m.core.Maintain(obj.ID)
	defer release()
	current, ok := m.core.State.Object(obj.ID)
	if !ok || !current.Live || current.State != state.Replicated || current.LayoutEpoch != obj.LayoutEpoch || current.ReplicaReclaimLSN != 0 {
		return
	}
	if current.PendingMove == nil || *current.PendingMove != *move {
		if !m.change(current, state.LayoutSet{ObjectID: obj.ID, State: state.Replicated, PendingMove: move}) {
			return
		}
		current, ok = m.core.State.Object(obj.ID)
		if !ok || !current.Live || current.PendingMove == nil || *current.PendingMove != *move {
			return
		}
	}
	chunk := current.Chunks[move.Index]
	old := chunk.Replicas[move.Position]
	if !m.core.NodeUp(move.Target) || !m.copyReplica(current, chunk, old, move.Target, "repair", epoch) {
		return
	}
	if m.change(current, state.LayoutSet{ObjectID: obj.ID, State: state.Replicated, FinishMove: true}) {
		m.core.PlanBytes(move.Target, chunk.Length)
	}
}

func (m *Monitor) saveRisk(risk state.RiskEpisode, epoch uint64) bool {
	_, err := m.core.Mutate(state.RecRiskEpisode, func() (any, error) {
		if _, current, _ := m.core.Role(); current != epoch {
			return nil, cluster.ErrNotPrimary
		}
		return risk, nil
	})
	return err == nil
}

// Persist each delivery before contacting the webhook. If the primary disappears
// after sending it, its successor can retry the same body and close the same episode.
func (m *Monitor) updateRisk(affected uint64, missing map[string]bool, epoch uint64, now time.Time) {
	if m.core.Inv.AlertURL == "" {
		return
	}
	risk := m.core.State.Risk()
	if risk.Pending == "" {
		switch {
		case risk.SinceNS == 0:
			if affected > 0 {
				m.saveRisk(state.RiskEpisode{SinceNS: now.UnixNano()}, epoch)
			}
			return
		case affected == 0:
			if risk.EventID == "" {
				m.saveRisk(state.RiskEpisode{}, epoch)
				return
			}
			risk.Pending = "resolved"
		case risk.EventID != "" || now.Sub(time.Unix(0, risk.SinceNS)) < time.Minute:
			return
		default:
			risk.Pending = "firing"
			risk.EventID = fmt.Sprintf("%s/%d/%d", m.core.Self.ID, epoch, risk.SinceNS)
			risk.Chunks = affected
			for id := range missing {
				risk.Nodes = append(risk.Nodes, id)
			}
			sort.Strings(risk.Nodes)
		}
	}
	// Reserve each attempt in the log before sending it. A successor that
	// takes over during the final HTTP call must not spend that retry again.
	const maxAttempts = 6
	if risk.Attempts < maxAttempts {
		risk.Attempts++
		if !m.saveRisk(risk, epoch) {
			return
		}
		if role, current, _ := m.core.Role(); role != "primary" || current != epoch {
			return
		}
		if !m.alert(risk) && risk.Attempts < maxAttempts {
			return
		}
	}
	if risk.Pending == "resolved" {
		risk = state.RiskEpisode{}
	} else {
		risk.Pending, risk.Attempts = "", 0
	}
	m.saveRisk(risk, epoch)
}

func (m *Monitor) alert(risk state.RiskEpisode) bool {
	body, err := json.Marshal(map[string]any{
		"schema": "tidewater-alert-v1", "cluster_id": m.core.Inv.ClusterID, "event_id": risk.EventID,
		"alert": "durability_at_risk", "state": risk.Pending,
		"details": map[string]any{"chunks": strconv.FormatUint(risk.Chunks, 10), "nodes": risk.Nodes},
	})
	if err != nil {
		return false
	}
	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Post(m.core.Inv.AlertURL, "application/json", bytes.NewReader(body))
	if err != nil {
		return false
	}
	response.Body.Close()
	return response.StatusCode >= 200 && response.StatusCode < 300
}

// repairDamage rebuilds a damaged container in place if the layout names it, and removes it
// if nothing does. The damaged chunk of an upload waits for the commit, and that of an
// unfinished restore or move for its publication.
func (m *Monitor) repairDamage(node string, damage chunkclient.Corruption, epoch uint64) {
	obj, exists := m.core.State.Object(damage.ObjectID)
	switch {
	case !exists && !m.core.State.Forgotten(damage.ObjectID):
	case !exists || !obj.Live || !wanted(obj, node, damage):
		if err := m.core.Chunks.Discard(node, damage, epoch); err != nil {
			log.Printf("discarding a damaged container on %s: %v", node, err)
		}
	case damage.Kind == "replica":
		m.repairReplica(obj.ID, damage.ChunkIndex, node, true, epoch)
	default:
		m.repairFragment(obj.ID, damage.Stripe, damage.Generation, damage.Position, node, true, epoch)
	}
}

// wanted reports whether the layout or a plan names the location.
func wanted(obj *state.Object, node string, damage chunkclient.Corruption) bool {
	if damage.Kind != "replica" {
		return slices.ContainsFunc(obj.Stripes, func(stripe state.Stripe) bool {
			return stripe.Index == damage.Stripe && stripe.Generation == damage.Generation &&
				slices.Index(stripe.Nodes, node) == damage.Position
		})
	}
	index, move := int(damage.ChunkIndex), obj.PendingMove
	return index < len(obj.Chunks) && slices.Contains(obj.Chunks[index].Replicas, node) ||
		index < len(obj.RestoreReplicas) && slices.Contains(obj.RestoreReplicas[index], node) ||
		move != nil && move.Index == damage.ChunkIndex && move.Target == node
}

func (m *Monitor) repairReplica(id uint64, index uint32, node string, scrub bool, epoch uint64) {
	release := m.core.Maintain(id)
	defer release()

	obj, ok := m.core.State.Object(id)
	if !ok || !obj.Live || (obj.State != state.Replicated && (obj.State != state.Encoding || !scrub)) ||
		int(index) >= len(obj.Chunks) {
		return
	}
	chunk := obj.Chunks[index]
	position := slices.Index(chunk.Replicas, node)
	if position < 0 {
		return
	}
	target, class := node, "scrub"
	if !scrub {
		class = "repair"
		excluded := chunk.Replicas
		if obj.RetiredCycle == obj.ReplicaCycle && int(index) < len(obj.RetiredReplicas) {
			excluded = append(excluded, obj.RetiredReplicas[index]...)
		}
		target = m.replacement(node, excluded)
		if target == "" {
			return
		}
	}
	if m.copyReplica(obj, chunk, node, target, class, epoch) && !scrub {
		replicas := make([][]string, len(obj.Chunks))
		for i, ch := range obj.Chunks {
			replicas[i] = ch.Replicas
		}
		replicas[index][position] = target
		m.change(obj, state.LayoutSet{ObjectID: id, State: obj.State, Replicas: replicas, AtMS: time.Now().UnixMilli()})
	}
}

func (m *Monitor) copyReplica(obj *state.Object, chunk state.Chunk, avoid, target, class string, epoch uint64) bool {
	url, err := m.core.Chunks.PeerURL(target)
	if err != nil {
		return false
	}
	request := chunkclient.RepairRequest{
		ReplicaCycle: obj.ReplicaCycle,
		ObjectID:     strconv.FormatUint(obj.ID, 10), ObjectSize: strconv.FormatUint(obj.Size, 10),
		Index: chunk.Index, Length: chunk.Length, CRC32C: chunk.CRC32C,
		Target: chunkclient.Source{Node: target, URL: url}, Class: class,
	}
	m.core.PendingRepair.Add(1)
	defer m.core.PendingRepair.Add(^uint64(0))
	for _, source := range chunk.Replicas {
		if source == avoid || !m.core.NodeUp(source) {
			continue
		}
		if m.core.Chunks.Repair(source, request, epoch) == nil {
			return true
		}
	}
	return false
}

func (m *Monitor) replacement(old string, excluded []string) string {
	node, _ := m.core.Inv.Node(old)
	for _, candidate := range placement.FromInventory(m.core.Inv, m.core.NodeUp, m.core.UsedBytes) {
		if candidate.Rack == node.Rack && !slices.Contains(excluded, candidate.ID) {
			return candidate.ID
		}
	}
	return ""
}

func (m *Monitor) change(old *state.Object, change state.LayoutSet) bool {
	_, err := m.core.Mutate(state.RecLayoutSet, func() (any, error) {
		current, ok := m.core.State.Object(old.ID)
		if !ok || !current.Live || current.LayoutEpoch != old.LayoutEpoch || current.State != old.State {
			return nil, fmt.Errorf("layout changed")
		}
		return change, nil
	})
	return err == nil
}

func (m *Monitor) repairFragment(id uint64, index, generation uint32, position int, node string, scrub bool, epoch uint64) {
	release := m.core.Maintain(id)
	defer release()

	obj, ok := m.core.State.Object(id)
	if !ok || !obj.Live || (obj.State != state.ReplicasReclaimed && obj.State != state.ECDurable && obj.State != state.Rehydrating) ||
		int(index) >= len(obj.Stripes) {
		return
	}
	stripe := obj.Stripes[index]
	if stripe.Generation != generation || position < 0 || position >= len(stripe.Nodes) || stripe.Nodes[position] != node {
		return
	}
	target, class := node, "scrub"
	if !scrub {
		class = "repair"
		target = m.replacement(node, stripe.Nodes)
		if target == "" {
			return
		}
	}
	url, err := m.core.Chunks.PeerURL(target)
	if err != nil {
		return
	}
	request := chunkclient.RestoreRequest{
		ObjectID: strconv.FormatUint(obj.ID, 10), ObjectSize: strconv.FormatUint(obj.Size, 10),
		Stripe: index, Generation: generation, Class: class,
		Target: &chunkclient.FragmentSource{Position: position, URL: url},
	}
	coordinator := ""
	for pos, source := range stripe.Nodes {
		if source == "" || source == node || !m.core.NodeUp(source) {
			continue
		}
		url, err := m.core.Chunks.PeerURL(source)
		if err != nil {
			continue
		}
		request.Sources = append(request.Sources, chunkclient.FragmentSource{Position: pos, URL: url})
		if coordinator == "" {
			coordinator = source
		}
	}
	if coordinator == "" {
		return
	}
	first := int(index) * 6
	for i := first; i < first+6 && i < len(obj.Chunks); i++ {
		chunk := obj.Chunks[i]
		request.Chunks = append(request.Chunks, chunkclient.RestoreChunk{
			Position: i - first, Length: chunk.Length, CRC32C: chunk.CRC32C,
		})
	}
	m.core.PendingRepair.Add(1)
	defer m.core.PendingRepair.Add(^uint64(0))
	if m.core.Chunks.Restore(coordinator, request, epoch) == nil && !scrub {
		stripes := make([]state.StripeSet, len(obj.Stripes))
		for pos, current := range obj.Stripes {
			stripes[pos] = state.StripeSet{Index: current.Index, Generation: current.Generation, Nodes: current.Nodes}
		}
		stripes[index].Nodes[position] = target
		m.change(obj, state.LayoutSet{ObjectID: id, State: obj.State, Stripes: stripes, AtMS: time.Now().UnixMilli()})
	}
}
