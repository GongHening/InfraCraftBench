// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package placement

import "testing"

func cluster() []Candidate {
	var out []Candidate
	racks := []string{"r1", "r2", "r3"}
	for i := 0; i < 12; i++ {
		out = append(out, Candidate{ID: string(rune('a' + i)), Rack: racks[i/4], Used: uint64(i % 4)})
	}
	return out
}

func TestReplicasUseThreeRacks(t *testing.T) {
	nodes, err := Replicas(cluster(), nil)
	if err != nil {
		t.Fatal(err)
	}
	racks := map[string]bool{}
	for _, id := range nodes {
		for _, c := range cluster() {
			if c.ID == id {
				racks[c.Rack] = true
			}
		}
	}
	if len(nodes) != 3 || len(racks) != 3 {
		t.Fatalf("replicas %v span racks %v", nodes, racks)
	}
}

func TestReplicasHonourExclusions(t *testing.T) {
	nodes, err := Replicas(cluster(), map[string]bool{"a": true, "e": true, "i": true})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range nodes {
		if id == "a" || id == "e" || id == "i" {
			t.Fatalf("excluded node chosen: %v", nodes)
		}
	}
}

func TestReplicasNeedThreeRacks(t *testing.T) {
	two := cluster()[:8]
	if _, err := Replicas(two, nil); err != ErrNoCapacity {
		t.Fatalf("expected ErrNoCapacity, got %v", err)
	}
}

func TestFragmentsAreDistinct(t *testing.T) {
	nodes, err := Fragments(cluster(), 9)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, id := range nodes {
		if seen[id] {
			t.Fatalf("duplicate node %s", id)
		}
		seen[id] = true
	}
}
