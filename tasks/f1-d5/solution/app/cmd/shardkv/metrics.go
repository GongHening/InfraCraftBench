package main

import (
	"fmt"
	"net/http"
	"slices"

	"kvref/internal/raft"
	"kvref/internal/server"
)

func (s *Service) clusterGauges() server.ClusterGauges {
	observed := server.ClusterGauges{Lag: make(map[string]uint64)}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, g := range s.groups {
		observed.IsLeader = observed.IsLeader || g.node.Status().Role == raft.RoleLeader
		observed.LeaderChanges += g.node.LeaderChanges()
		for peer, lag := range g.node.Lag() {
			observed.Lag[peer] += lag
		}
	}
	return observed
}

func (s *Service) serveMetrics(w http.ResponseWriter, _ *http.Request) {
	table := s.table.Load()
	live, used := s.totals(table)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	s.meters.Write(w, s.schema, live, used)
	shards := 0
	if table != nil {
		for _, shard := range table.Shards {
			if slices.Contains(shard.Replicas, s.self.ID) {
				shards++
			}
		}
	}
	fmt.Fprintf(w, "# TYPE kv_shards gauge\nkv_shards %d\n", shards)
	fmt.Fprintf(w, "# TYPE kv_shard_moves_total counter\nkv_shard_moves_total %d\n", s.moves.Load())
	fmt.Fprintf(w, "# TYPE kv_route_refresh_total counter\nkv_route_refresh_total %d\n", s.refreshes.Load())
}
