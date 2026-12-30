// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package migrate

import (
	"slices"
	"testing"
	"time"

	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/config"
	"tidewater/meta/internal/state"
)

func TestRestoreReplacesDeadTarget(t *testing.T) {
	inv := &config.Inventory{}
	for _, id := range []string{"a1", "a2", "b1", "c1"} {
		inv.Nodes = append(inv.Nodes, config.Node{ID: id, Rack: id[:1], Role: "chunk"})
	}
	core := cluster.New(inv, config.Node{ID: "meta-a"}, state.New(), nil)
	core.Started = time.Now().Add(-time.Minute)
	for _, id := range []string{"a2", "b1", "c1"} {
		core.NoteHeartbeat(id, 0)
	}
	obj := &state.Object{ID: state.FirstObjectID, State: state.Rehydrating, Live: true,
		Chunks:          []state.Chunk{{Index: 0, Length: 1}},
		Stripes:         []state.Stripe{{Index: 0, Generation: 3}},
		RestoreReplicas: [][]string{{"a1", "b1", "c1"}}}
	change, err := New(core).rehydrate(obj, 1)
	if err != nil || change == nil || change.State != state.Rehydrating || len(change.RestoreReplicas) != 1 {
		t.Fatalf("rehydrate = %+v, %v", change, err)
	}
	targets := change.RestoreReplicas[0]
	slices.Sort(targets)
	if !slices.Equal(targets, []string{"a2", "b1", "c1"}) {
		t.Fatalf("new targets are %v", targets)
	}
}
