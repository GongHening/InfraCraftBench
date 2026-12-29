package main

import (
	"slices"
	"time"
)

const failureHold = 15 * time.Second

func (a *Internal) Alive(_ bool, ok *bool) error {
	*ok = a.s.self.Role == "data"
	return nil
}

func (s *Service) observeData(table *Table, now time.Time) map[string]bool {
	live := make(map[string]bool)
	for _, node := range table.Nodes {
		if node.State != "active" {
			delete(s.unreachable, node.ID)
			continue
		}
		var alive bool
		err := s.rpcCall(node.ID, "Alive", true, &alive, 350*time.Millisecond)
		if err == nil && alive {
			live[node.ID] = true
			delete(s.unreachable, node.ID)
		} else if s.unreachable[node.ID].IsZero() {
			s.unreachable[node.ID] = now
		}
	}
	return live
}

func (s *Service) repairCandidate(table *Table, ready map[string]bool, now time.Time) (Operation, bool) {
	load := make(map[string]int)
	for _, shard := range table.Shards {
		for _, voter := range shard.Replicas {
			load[voter]++
		}
	}
	active := []string{}
	for _, node := range table.Nodes {
		if ready[node.ID] && node.State == "active" {
			active = append(active, node.ID)
		}
	}
	slices.SortStableFunc(active, func(a, b string) int { return load[a] - load[b] })
	for _, shard := range table.Shards {
		available := 0
		for _, id := range shard.Replicas {
			if ready[id] {
				available++
			}
		}
		if available < len(shard.Replicas)/2+1 {
			continue
		}
		for _, source := range shard.Replicas {
			firstFailure := s.unreachable[source]
			if firstFailure.IsZero() || now.Sub(firstFailure) < failureHold {
				continue
			}
			for _, target := range active {
				if s.canMove(shard, source, target) {
					return Operation{Kind: "move", Parent: shard.ID, From: source, To: target}, true
				}
			}
		}
	}
	return Operation{}, false
}
