// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"testing"
	"time"
)

func TestAliasGateScopesPromotions(t *testing.T) {
	s := &Server{}
	first := s.aliasGate("acme", "guide")
	first.Lock()
	defer first.Unlock()
	if s.aliasGate("acme", "guide").TryRLock() {
		t.Fatal("resolution overtook an in-flight move of the same alias")
	}
	for _, key := range [][2]string{{"acme", "notes"}, {"birch", "guide"}} {
		other := s.aliasGate(key[0], key[1])
		if !other.TryLock() {
			t.Fatalf("unrelated promotion of %s/%s blocked", key[0], key[1])
		}
		other.Unlock()
	}
}

func TestAliasHistoryResolvesByArrival(t *testing.T) {
	var history aliasHistory
	base := time.Unix(1000, 0)
	at := func(ms int) time.Time { return base.Add(time.Duration(ms) * time.Millisecond) }
	if _, ok := history.targetAt("acme", "guide", at(0)); ok {
		t.Fatal("empty history must not override the registry")
	}
	// Move 3 -> 2 reached the router at 10 ms and committed at 15 ms.
	history.record("acme", "guide", aliasMove{arrived: at(10), committed: at(15), previous: 3})
	cases := []struct {
		arrived int
		want    int
		ok      bool
	}{
		{9, 3, true},  // arrived before the move
		{11, 3, true}, // within the arrival grace and before the commit
		{13, 0, false},
		{20, 0, false},
	}
	for _, c := range cases {
		got, ok := history.targetAt("acme", "guide", at(c.arrived))
		if ok != c.ok || got != c.want {
			t.Fatalf("arrival %d ms: got %d/%v, want %d/%v", c.arrived, got, ok, c.want, c.ok)
		}
	}
	// A second move 2 -> 1: a request that arrived before both still sees 3.
	history.record("acme", "guide", aliasMove{arrived: at(30), committed: at(34), previous: 2})
	if got, _ := history.targetAt("acme", "guide", at(5)); got != 3 {
		t.Fatalf("arrival before both moves resolved to %d", got)
	}
	if got, _ := history.targetAt("acme", "guide", at(25)); got != 2 {
		t.Fatalf("arrival between the moves resolved to %d", got)
	}
	if _, ok := history.targetAt("birch", "guide", at(5)); ok {
		t.Fatal("moves of another tenant must not apply")
	}
	// Old moves are pruned.
	history.record("acme", "guide", aliasMove{arrived: at(70000), committed: at(70004), previous: 1})
	if got, _ := history.targetAt("acme", "guide", at(5)); got != 1 {
		t.Fatalf("pruned history resolved an old arrival to %d", got)
	}
}
