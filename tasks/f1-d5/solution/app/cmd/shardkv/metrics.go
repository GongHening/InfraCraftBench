package main

import (
	"fmt"
	"net/http"
	"slices"

	"kvref/internal/raft"
	"kvref/internal/server"
)

func (s *Service) clusterGauges() map[string]server.ClusterGauges {
	s.mu.RLock()
	defer s.mu.RUnlock()
	observed := make(map[string]server.ClusterGauges, len(s.groups))
	for id, g := range s.groups {
		observed[id] = server.ClusterGauges{
			IsLeader:      g.node.Status().Role == raft.RoleLeader,
			LeaderChanges: g.node.LeaderChanges(),
			Lag:           g.node.Lag(),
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
