// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import "testing"

func TestRendezvousOrderIsStable(t *testing.T) {
	engines := []EngineAddr{{Node: "n1", URL: "http://a"}, {Node: "n2", URL: "http://b"}, {Node: "n3", URL: "http://c"}}
	r := NewRouter(engines)
	key := affinityKey([]Message{{Role: "system", Content: "You are a helpful assistant."}})
	first := r.Order(key)[0]
	for i := 0; i < 10; i++ {
		if got := r.Order(key)[0]; got != first {
			t.Fatalf("order changed: %v vs %v", got, first)
		}
	}
	r.healthy[first.URL] = false
	if r.Order(key)[0] == first {
		t.Fatal("unhealthy engine still preferred")
	}
	if r.Healthy() != 2 {
		t.Fatalf("healthy count %d", r.Healthy())
	}
}
