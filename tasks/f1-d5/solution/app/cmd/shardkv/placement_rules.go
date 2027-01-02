// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"bytes"
	"errors"
	"slices"
	"time"
)

// A membership operation may leave two or four voters between steps.
// Publish only a stable three-voter set, using the quorum-confirmed leader's
// view. Reordering the same voters does not change a shard's epoch.
func sameVoters(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for _, id := range a {
		if !slices.Contains(b, id) {
			return false
		}
	}
	return true
}

func (s *Service) stableVoters(t *Table, leader string, voters []string) bool {
	if len(voters) != 3 || !slices.Contains(voters, leader) || !s.zones(voters) {
		return false
	}
	for i, id := range voters {
		p := t.node(id)
		if p == nil || p.State != "active" || slices.Contains(voters[:i], id) {
			return false
		}
	}
	return true
}

func applyVoters(t *Table, shard *Shard, leader string, voters []string) {
	shard.Replicas = slices.Clone(voters)
	shard.Leader = leader
	shard.Epoch = t.Epoch + 1
}

var errPublishVoters = errors.New("publish new voters before sealing the split parent")

func (s *Service) confirmVoters(t *Table, sh *Shard, leader string, voters []string) bool {
	if !s.stableVoters(t, leader, voters) {
		return false
	}
	// An isolated former leader may still report its old membership.
	var confirmed bool
	if s.rpcCall(leader, "ConfirmLeader", sh.ID, &confirmed, 2500*time.Millisecond) != nil || !confirmed {
		return false
	}
	current, err := s.stateOf(leader, sh.ID)
	if err != nil || !current.Leading || !sameVoters(current.Voters, voters) {
		return false
	}
	applyVoters(t, sh, leader, current.Voters)
	return true
}

// For two zones, every shard requires one vote per zone. The possible
// totals of a zone must intersect [shards, 2*shards] and the per-node
// balance bounds. Count only whole votes.
func (s *Service) retirementFeasible(remaining []string, shards int) bool {
	count := len(remaining)
	if count < 3 || !s.zones(remaining) {
		return false
	}
	zones := map[string]int{}
	for _, id := range remaining {
		zones[s.hosts[id].Zone]++
	}
	low := (3*shards - 1) / count
	high := min(shards, (3*shards)/count+1)
	minVotes, maxVotes := 0, 0
	for _, size := range zones {
		lo, hi := max(shards, size*low), min(2*shards, size*high)
		if lo > hi {
			return false
		}
		minVotes += lo
		maxVotes += hi
	}
	return minVotes <= 3*shards && 3*shards <= maxVotes
}

func balanced(t *Table) bool {
	votes := map[string]int{}
	count := 0
	for _, node := range t.Nodes {
		if node.State == "active" {
			count++
		}
	}
	for _, shard := range t.Shards {
		for _, id := range shard.Replicas {
			votes[id]++
		}
	}
	for _, node := range t.Nodes {
		if node.State != "active" {
			if votes[node.ID] != 0 {
				return false
			}
			continue
		}
		delta := votes[node.ID]*count - 3*len(t.Shards)
		if delta < -count || delta > count {
			return false
		}
	}
	return count >= 3
}

// Even an empty range or one hot key at the lower bound may have a
// legal split. Find its immediate successor in the bounded byte keyspace.
func interiorKey(sh Shard, median []byte) []byte {
	if bytes.Compare(median, sh.Start) > 0 && (sh.End == nil || bytes.Compare(median, sh.End) < 0) {
		return median
	}
	key := slices.Clone(sh.Start)
	if len(key) < 1024 {
		key = append(key, 0)
	} else {
		i := len(key) - 1
		for i >= 0 && key[i] == 255 {
			i--
		}
		if i < 0 {
			return nil
		}
		key[i]++
		key = key[:i+1]
	}
	if sh.End != nil && bytes.Compare(key, sh.End) >= 0 {
		return nil
	}
	return key
}
