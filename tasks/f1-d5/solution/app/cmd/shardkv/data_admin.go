package main

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"time"

	"kvref/internal/replica"
)

func (s *Service) registerDataAdmin(mux *http.ServeMux) {
	mux.HandleFunc("POST /admin/v1/put-before", s.putBefore)
	mux.HandleFunc("GET /admin/v1/cluster", s.serveDataAdmin)
	mux.HandleFunc("GET /admin/v1/stats", s.serveDataAdmin)
	mux.HandleFunc("POST /admin/v1/snapshot", s.serveDataAdmin)
	mux.HandleFunc("POST /admin/v1/members", s.serveDataAdmin)
	mux.HandleFunc("DELETE /admin/v1/members/{id}", s.serveDataAdmin)
	mux.HandleFunc("POST /admin/v1/leader/transfer", s.serveDataAdmin)
}

func (s *Service) serveDataAdmin(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	id := r.URL.Query().Get("shard_id")
	if id == "" && r.Pattern == "GET /admin/v1/stats" {
		live, used := s.totals(s.table.Load())
		s.writeStats(w, live, used, 0, 0)
		return
	}
	if id == "" {
		writePlacementFailure(w, placementFailure(http.StatusBadRequest, "shard_id is required"))
		return
	}
	g := s.local(id)
	if g == nil {
		writePlacementFailure(w, placementFailure(http.StatusNotFound, "unknown local shard"))
		return
	}
	switch r.Pattern {
	case "GET /admin/v1/cluster":
		s.writeCluster(w, g)
	case "GET /admin/v1/stats":
		live, used, _ := g.eng.Stats()
		s.writeStats(w, live, used, g.node.LogBytes(), g.node.SnapshotIndex())
	case "POST /admin/v1/snapshot":
		if r.ContentLength != 0 && !readAdminJSON(w, r, &struct{}{}) {
			writePlacementFailure(w, placementFailure(http.StatusBadRequest, "malformed snapshot request"))
			return
		}
		// Reserve time for the response within the eight-second HTTP budget.
		ctx, cancel := context.WithDeadline(r.Context(), started.Add(7900*time.Millisecond))
		defer cancel()
		index, err := g.node.SnapshotContext(ctx, started)
		if err == nil {
			err = ctx.Err()
		}
		if errors.Is(err, replica.ErrSnapshotBusy) {
			writePlacementFailure(w, placementFailure(http.StatusConflict, "snapshot in progress"))
		} else if err != nil {
			writePlacementFailure(w, placementFailure(http.StatusServiceUnavailable, "snapshot completion was not confirmed"))
		} else {
			writeAdminJSON(w, http.StatusOK, map[string]string{"snapshot_index": strconv.FormatUint(index, 10)})
		}
	default:
		s.mutateDataGroup(w, r, g, started)
	}
}

func (s *Service) writeStats(w http.ResponseWriter, live, used, wal int64, snap uint64) {
	writeAdminJSON(w, http.StatusOK, map[string]string{
		"live_keys": strconv.FormatInt(live, 10), "used_bytes": strconv.FormatInt(used, 10),
		"capacity_bytes": strconv.FormatInt(s.inv.Config.Capacity, 10),
		"connections":    strconv.FormatInt(s.connections.Load(), 10),
		"wal_bytes":      strconv.FormatInt(wal, 10), "snapshot_index": strconv.FormatUint(snap, 10),
	})
}

type ClusterMember struct {
	ID      string `json:"id"`
	Applied uint64 `json:"applied_index,string"`
}

type ClusterReply struct {
	ID      string          `json:"shard_id"`
	Leader  *string         `json:"leader"`
	Members []ClusterMember `json:"members"`
	Commit  uint64          `json:"commit_index,string"`
}

func (s *Service) clusterState(g *group) (ClusterReply, bool) {
	view := g.node.ClusterStatus()
	commit, ok := g.node.CommittedIndex()
	if !ok {
		return ClusterReply{}, false
	}
	members := make([]ClusterMember, 0, len(view.Members))
	for _, name := range view.Members {
		applied := view.AppliedIndex
		if name != s.self.ID {
			state, err := s.stateOf(name, g.def.ID)
			applied = 0
			if err == nil {
				applied = state.Applied
			}
		}
		members = append(members, ClusterMember{ID: name, Applied: applied})
	}
	return ClusterReply{ID: g.def.ID, Leader: view.Leader, Members: members, Commit: commit}, true
}

func (s *Service) writeCluster(w http.ResponseWriter, g *group) {
	value, ok := s.clusterState(g)
	if !ok {
		writePlacementFailure(w, placementFailure(http.StatusServiceUnavailable, "local replica unavailable"))
		return
	}
	writeAdminJSON(w, http.StatusOK, value)
}

func (s *Service) mutateDataGroup(w http.ResponseWriter, r *http.Request, g *group, started time.Time) {
	var action, target string
	if r.Method == http.MethodDelete {
		action, target = "remove", r.PathValue("id")
	} else {
		var input struct {
			ID string `json:"id"`
		}
		if !readAdminJSON(w, r, &input) || input.ID == "" {
			writePlacementFailure(w, placementFailure(http.StatusBadRequest, "malformed membership request"))
			return
		}
		action, target = "add", input.ID
		if r.Pattern == "POST /admin/v1/leader/transfer" {
			action = "transfer"
		}
	}
	if host, ok := s.hosts[target]; !ok || host.Role != "data" {
		writePlacementFailure(w, placementFailure(http.StatusNotFound, "unknown data node"))
		return
	}
	targetGroup := MemberRequest{g.def.ID, target, action}
	leader := g.node.Status().Leader
	var result MemberReply
	for attempt := 0; attempt < 2; attempt++ {
		if !slices.Contains(g.node.Status().Members, leader) {
			writePlacementFailure(w, placementFailure(http.StatusServiceUnavailable, "shard leader unavailable"))
			return
		}
		var err error
		if leader == s.self.ID {
			err = (&Internal{s}).Member(targetGroup, &result)
		} else {
			err = s.rpcCall(leader, "Member", targetGroup, &result, 9*time.Second)
		}
		if err != nil {
			writePlacementFailure(w, placementFailure(http.StatusServiceUnavailable, "membership result unavailable"))
			return
		}
		if result.Code != http.StatusTemporaryRedirect || result.Leader == leader {
			break
		}
		leader = result.Leader
	}
	if result.Code != http.StatusOK {
		code := result.Code
		switch code {
		case http.StatusBadRequest, http.StatusNotFound, http.StatusConflict:
		default:
			code = http.StatusServiceUnavailable
		}
		writePlacementFailure(w, placementFailure(code, "membership did not change"))
		return
	}
	if result.Cluster.ID == "" {
		writePlacementFailure(w, placementFailure(http.StatusServiceUnavailable, "committed member view unavailable"))
		return
	}
	if action != "transfer" && len(result.Cluster.Members) == 3 && result.Cluster.Leader != nil {
		voters := make([]string, 0, 3)
		for _, member := range result.Cluster.Members {
			voters = append(voters, member.ID)
		}
		// Keep a completed replacement and the next split in catalog order.
		deadline := started.Add(7900 * time.Millisecond)
		if action == "remove" {
			deadline = started.Add(9900 * time.Millisecond)
		}
		for {
			t := s.table.Load()
			if t != nil && !s.stableVoters(t, *result.Cluster.Leader, voters) {
				break
			}
			if t != nil && (t.shard(g.def.ID) == nil || sameVoters(t.shard(g.def.ID).Replicas, voters)) {
				break
			}
			if time.Now().After(deadline) {
				writePlacementFailure(w, placementFailure(http.StatusServiceUnavailable, "membership publication unavailable"))
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	writeAdminJSON(w, http.StatusOK, result.Cluster)
}
