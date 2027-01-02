// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"bytes"
	"testing"

	"kvref/internal/engine"
)

func placementFixture() (*Service, Table) {
	s := &Service{data: []string{"n1", "n2", "n3", "n4", "n5"}, hosts: map[string]Host{}}
	for i, id := range s.data {
		s.hosts[id] = Host{Zone: []string{"a", "b"}[i%2]}
	}
	s.inv.Config = Config{Active: s.data[:4], Initial: 8}
	return s, s.initial()
}

func TestStableVoterReplacement(t *testing.T) {
	s, table := placementFixture()
	parent := &table.Shards[0]
	for _, voters := range [][]string{{"n1", "n2"}, {"n1", "n2", "n3", "n4"}, {"n1", "n2", "n2"}, {"n1", "n2", "n5"}} {
		if s.stableVoters(&table, "n1", voters) {
			t.Fatalf("unstable %v", voters)
		}
	}
	voters := []string{"n1", "n2", "n4"}
	if !s.stableVoters(&table, "n1", voters) {
		t.Fatal("eligible follower replacement ignored")
	}
	applyVoters(&table, parent, "n1", voters)
	voters[2] = "n3"
	if !sameVoters(parent.Replicas, []string{"n4", "n2", "n1"}) || parent.Epoch != 2 || sameVoters(parent.Replicas, voters) {
		t.Fatalf("voter replacement %+v", parent)
	}
}

func TestRetirementPlacement(t *testing.T) {
	s, table := placementFixture()
	if !balanced(&table) || !s.retirementFeasible([]string{"n1", "n2", "n4", "n5"}, 8) ||
		s.retirementFeasible([]string{"n1", "n3", "n4", "n5"}, 8) {
		t.Fatal("two-zone arithmetic")
	}
	// Four shards on four active nodes allow exactly four votes on a sole zone member.
	if !s.retirementFeasible([]string{"n1", "n3", "n4", "n5"}, 4) {
		t.Fatal("mean plus one is allowed")
	}
	table.Shards[0].Replicas = table.Shards[1].Replicas
	if !balanced(&table) {
		t.Fatal("one vote deviation is allowed")
	}
	table.Shards[4].Replicas = table.Shards[1].Replicas
	if balanced(&table) {
		t.Fatal("two votes off the mean")
	}
}

func TestInteriorHotLowerBound(t *testing.T) {
	_, table := placementFixture()
	sh := table.Shards[1]
	e := engine.New(1 << 20)
	if _, result, _ := e.Put(sh.Start, []byte("value"), false, 0, 0); result != engine.OK {
		t.Fatal(result)
	}
	key := interiorKey(sh, e.SplitKey())
	if bytes.Compare(key, sh.Start) <= 0 || bytes.Compare(key, sh.End) >= 0 {
		t.Fatalf("not interior: %x", key)
	}
	if key := interiorKey(Shard{Start: []byte{1}, End: []byte{1, 0}}, nil); key != nil {
		t.Fatal("no interior key")
	}
	if key := interiorKey(Shard{Start: bytes.Repeat([]byte{255}, 1024)}, nil); key != nil {
		t.Fatal("no successor")
	}
	if key := interiorKey(sh, []byte{0x28}); !bytes.Equal(key, []byte{0x28}) {
		t.Fatal("ignored valid median")
	}
}
