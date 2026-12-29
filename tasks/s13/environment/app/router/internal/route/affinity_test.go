// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package route

import (
	"testing"

	"halyard/router/internal/config"
)

func testPool() *Pool {
	cfg := &config.Config{Stable: "sim-7b/v1", Replicas: []config.Replica{
		{Name: "r1", URL: "http://r1", Release: "sim-7b/v1"},
		{Name: "r2", URL: "http://r2", Release: "sim-7b/v1"},
		{Name: "r3", URL: "http://r3", Release: "sim-7b/v1"},
	}}
	return NewPool(cfg)
}

func TestChainHashesFullBlocksOnly(t *testing.T) {
	tokens := make([]uint32, 47)
	for i := range tokens {
		tokens[i] = uint32(100 + i)
	}
	hashes := ChainHashes(tokens, 0)
	if len(hashes) != 2 {
		t.Fatalf("got %d hashes, want 2", len(hashes))
	}
	again := ChainHashes(tokens[:32], 0)
	if again[0] != hashes[0] || again[1] != hashes[1] {
		t.Fatal("chain must depend only on the prefix")
	}
	if capped := ChainHashes(tokens, 1); len(capped) != 1 {
		t.Fatal("maxBlocks cap ignored")
	}
}

func TestChooseLongestPrefix(t *testing.T) {
	pool := testPool()
	index := NewDigestIndex()
	tokens := make([]uint32, 64)
	hashes := ChainHashes(tokens, 0)
	index.sets["r2"] = map[uint64]struct{}{hashes[0]: {}, hashes[1]: {}}
	index.sets["r3"] = map[uint64]struct{}{hashes[0]: {}}
	r, n := pool.Choose("sim-7b/v1", hashes, index)
	if r.Name != "r2" || n != 2 {
		t.Fatalf("chose %s with %d blocks", r.Name, n)
	}
}

func TestDrainingReplicaIsNotEligible(t *testing.T) {
	pool := testPool()
	if err := pool.SetReplica("r1", Draining, ""); err != nil {
		t.Fatal(err)
	}
	for _, r := range pool.Eligible("sim-7b/v1") {
		if r.Name == "r1" {
			t.Fatal("draining replica eligible")
		}
	}
}

func TestUnknownModel(t *testing.T) {
	pool := testPool()
	if _, err := pool.PickRelease("sim-7b-v9"); err != ErrUnknownModel {
		t.Fatalf("got %v", err)
	}
	if release, err := pool.PickRelease("sim-7b"); err != nil || release != "sim-7b/v1" {
		t.Fatalf("got %q %v", release, err)
	}
}
