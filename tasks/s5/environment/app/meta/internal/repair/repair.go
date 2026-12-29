// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package repair watches chunk-node heartbeats and re-replicates chunks of nodes
// that stop reporting.
package repair

import (
	"log"
	"strconv"
	"sync"
	"time"

	"tidewater/meta/internal/chunkclient"
	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/placement"
	"tidewater/meta/internal/state"
)

// Monitor tracks node liveness on the primary.
type Monitor struct {
	core *cluster.Core
	down map[string]bool
}

// New creates a monitor.
func New(core *cluster.Core) *Monitor {
	return &Monitor{core: core, down: map[string]bool{}}
}

// Run checks liveness every two seconds and starts repair as soon as a node is down.
func (m *Monitor) Run() {
	for {
		time.Sleep(2 * time.Second)
		if !m.core.IsPrimary() {
			continue
		}
		for _, n := range m.core.Inv.ByRole("chunk") {
			up := m.core.NodeUp(n.ID)
			switch {
			case !up && !m.down[n.ID]:
				m.down[n.ID] = true
				m.record(n.ID, "down")
				go m.repairNode(n.ID)
			case up && m.down[n.ID]:
				delete(m.down, n.ID)
				m.record(n.ID, "up")
			}
		}
	}
}

func (m *Monitor) record(node, st string) {
	if _, err := m.core.Mutate(state.RecNodeState, func() (any, error) {
		return state.NodeState{Node: node, State: st, AtMS: time.Now().UnixMilli()}, nil
	}); err != nil {
		log.Printf("record node %s %s: %v", node, st, err)
	}
}

func (m *Monitor) repairNode(dead string) {
	_, epoch, _ := m.core.Role()
	var wg sync.WaitGroup
	for _, obj := range m.core.State.Objects() {
		if !obj.Live {
			continue
		}
		for _, ch := range obj.Chunks {
			if !contains(ch.Replicas, dead) {
				continue
			}
			wg.Add(1)
			go func(obj *state.Object, ch state.Chunk) {
				defer wg.Done()
				m.repairChunk(obj, ch, dead, epoch)
			}(obj, ch)
		}
		for _, st := range obj.Stripes {
			if contains(st.Nodes, dead) {
				// Rebuilding a fragment needs the decoder path in tidechunk.
				log.Printf("repair: object %d stripe %d has a fragment on %s; fragment repair is not supported", obj.ID, st.Index, dead)
			}
		}
	}
	wg.Wait()
	log.Printf("repair of %s finished", dead)
}

func (m *Monitor) repairChunk(obj *state.Object, ch state.Chunk, dead string, epoch uint64) {
	exclude := map[string]bool{}
	for _, r := range ch.Replicas {
		exclude[r] = true
	}
	// Any node outside the current replica set will do; the rebalancer restores rack
	// spread later.
	var target string
	for _, c := range placement.FromInventory(m.core.Inv, m.core.NodeUp, m.core.UsedBytes) {
		if !exclude[c.ID] {
			target = c.ID
			break
		}
	}
	var source string
	for _, r := range ch.Replicas {
		if r != dead && m.core.NodeUp(r) {
			source = r
			break
		}
	}
	if target == "" || source == "" {
		log.Printf("repair: no source or target for object %d chunk %d", obj.ID, ch.Index)
		return
	}
	url, err := m.core.Chunks.URL(target)
	if err != nil {
		log.Printf("repair: %v", err)
		return
	}
	req := chunkclient.RepairRequest{
		ObjectID:   strconv.FormatUint(obj.ID, 10),
		ObjectSize: strconv.FormatUint(obj.Size, 10),
		Index:      ch.Index,
		Length:     ch.Length,
		CRC32C:     ch.CRC32C,
		Target:     chunkclient.Source{Node: target, URL: url},
	}
	if err := m.core.Chunks.Repair(source, req, epoch); err != nil {
		log.Printf("repair: object %d chunk %d from %s to %s: %v", obj.ID, ch.Index, source, target, err)
		return
	}
	m.core.PlanBytes(target, ch.Length)
	if _, err := m.core.Mutate(state.RecLayoutSet, func() (any, error) {
		cur, ok := m.core.State.Object(obj.ID)
		if !ok {
			return nil, errGone
		}
		replicas := make([][]string, len(cur.Chunks))
		for i, c := range cur.Chunks {
			replicas[i] = c.Replicas
			if c.Index == ch.Index {
				var next []string
				for _, r := range c.Replicas {
					if r != dead {
						next = append(next, r)
					}
				}
				replicas[i] = append(next, target)
			}
		}
		return state.LayoutSet{ObjectID: obj.ID, State: cur.State, Replicas: replicas, AtMS: time.Now().UnixMilli()}, nil
	}); err != nil {
		log.Printf("repair: record object %d chunk %d: %v", obj.ID, ch.Index, err)
	}
}

type goneError struct{}

func (goneError) Error() string { return "object no longer exists" }

var errGone = goneError{}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}
