// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package assign

import (
	"testing"

	"wren/coord/internal/manifest"
)

func testManifest() *manifest.Manifest {
	m := &manifest.Manifest{}
	for s, name := range []string{"a", "b"} {
		src := manifest.Source{Name: name, Index: s}
		for h := 0; h < 3; h++ {
			src.Shards = append(src.Shards, manifest.Shard{Name: name, Path: name, Index: h})
		}
		m.Sources = append(m.Sources, src)
	}
	return m
}

func TestWeightedRoundRobin(t *testing.T) {
	a := New(testManifest(), []int{2, 1}, 3)
	units := a.Next("w0")
	if len(units) != 3 {
		t.Fatalf("expected 3 units, got %d", len(units))
	}
	counts := map[int]int{}
	for _, u := range units {
		counts[u.Source]++
	}
	if counts[0] != 2 || counts[1] != 1 {
		t.Fatalf("unexpected split %v", counts)
	}
}

func TestReleaseRequeuesUnfinishedUnits(t *testing.T) {
	a := New(testManifest(), []int{1, 0}, 2)
	first := a.Next("w0")
	a.Complete("w0", first[0].Source, first[0].Shard)
	if got := a.Release("w0"); got != 1 {
		t.Fatalf("expected one requeued unit, got %d", got)
	}
	next := a.Next("w1")
	if next[0].Shard != first[1].Shard {
		t.Fatalf("requeued shard not handed out first: %+v", next)
	}
	if a.Pending("w1") != 2 {
		t.Fatalf("pending %d", a.Pending("w1"))
	}
}

func TestSourcesRestartAfterLastShard(t *testing.T) {
	a := New(testManifest(), []int{1, 0}, 4)
	a.Next("w0")
	if passes := a.Passes(); passes[0] != 1 {
		t.Fatalf("expected a second pass, got %v", passes)
	}
}
