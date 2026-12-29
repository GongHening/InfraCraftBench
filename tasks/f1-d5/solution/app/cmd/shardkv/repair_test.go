package main

import (
	"testing"
	"time"
)

func TestRepairNeedsSustainedFailureAndAnotherZone(t *testing.T) {
	now := time.Unix(100, 0)
	table := &Table{
		Nodes: []Placement{{ID: "n1", State: "active"}, {ID: "n2", State: "active"},
			{ID: "n3", State: "active"}, {ID: "n4", State: "active"}, {ID: "n5", State: "spare"}},
		Shards: []Shard{{ID: "s0", Replicas: []string{"n1", "n2", "n3"}}},
	}
	s := &Service{
		hosts: map[string]Host{"n1": {Zone: "a"}, "n2": {Zone: "b"}, "n3": {Zone: "a"},
			"n4": {Zone: "b"}, "n5": {Zone: "b"}},
		unreachable: map[string]time.Time{"n2": now.Add(-time.Second)},
	}
	live := map[string]bool{"n1": true, "n3": true, "n4": true, "n5": true}
	if _, ok := s.repairCandidate(table, live, now); ok {
		t.Fatal("transient connectivity loss initiated a voting change")
	}
	s.unreachable["n2"] = now.Add(-failureHold)
	repair, ok := s.repairCandidate(table, live, now)
	if !ok || repair.Parent != "s0" || repair.From != "n2" || repair.To != "n4" {
		t.Fatalf("unexpected repair %+v, available=%v", repair, ok)
	}
	s.hosts["n4"] = Host{Zone: "a"}
	if _, ok := s.repairCandidate(table, live, now); ok {
		t.Fatal("repair moved the last other-zone voter or used a spare")
	}
}
