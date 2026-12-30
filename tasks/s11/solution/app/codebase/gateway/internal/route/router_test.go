// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package route

import "testing"

func registryWith(replicas ...Replica) *Registry {
	r := NewRegistry("http://127.0.0.1:1", "")
	r.replicas = replicas
	return r
}

func TestPickSkipsUnreadyAndExcluded(t *testing.T) {
	rt := NewRouter(registryWith(
		Replica{Node: "n1", Address: "a1", Ready: false},
		Replica{Node: "n2", Address: "a2", Ready: true},
		Replica{Node: "n3", Address: "a3", Ready: true},
	))
	rep, ok := rt.Pick(map[string]bool{"n2": true}, 0, 100)
	if !ok || rep.Node != "n3" {
		t.Fatalf("picked %+v %v", rep, ok)
	}
	if _, ok := rt.Pick(map[string]bool{"n2": true, "n3": true}, 0, 100); ok {
		t.Fatal("expected no candidate")
	}
}

func TestPickPrefersLeastOutstanding(t *testing.T) {
	rt := NewRouter(registryWith(Replica{Node: "n1", Ready: true}, Replica{Node: "n2", Ready: true}))
	rt.Acquire("n1")
	rt.Acquire("n1")
	rep, _ := rt.Pick(nil, 0, 100)
	if rep.Node != "n2" {
		t.Fatalf("picked %s", rep.Node)
	}
	rt.Release("n1")
	rt.Release("n1")
	rt.Release("n1")
	if rt.outstanding["n1"] != 0 {
		t.Fatal("release below zero")
	}
}

func TestEstimateBlocks(t *testing.T) {
	if EstimateBlocks(0, 32) != 1 || EstimateBlocks(6400, 32) != 51 {
		t.Fatalf("estimate %d %d", EstimateBlocks(0, 32), EstimateBlocks(6400, 32))
	}
}
