// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package migrate

import (
	"strconv"
	"testing"
	"time"

	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/config"
	"tidewater/meta/internal/state"
	"tidewater/meta/internal/wal"
)

func TestForceChecksLargestStripeBeforeQueueing(t *testing.T) {
	log, err := wal.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	inv := &config.Inventory{}
	core := cluster.New(inv, config.Node{ID: "meta-a"}, state.New(), log)
	core.Started = time.Now().Add(-time.Minute)
	for _, id := range []string{"a1", "a2", "a3", "a4", "b1", "b2", "b3", "b4", "c1", "c2", "c3", "c4"} {
		inv.Nodes = append(inv.Nodes, config.Node{ID: id, Rack: id[:1], Role: "chunk"})
		if id[0] != 'c' {
			core.NoteHeartbeat(id, 0)
		}
	}
	if err := core.Promote(1, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	appendRecord := func(kind uint32, value any) {
		t.Helper()
		if _, err := core.Mutate(kind, func() (any, error) { return value, nil }); err != nil {
			t.Fatal(err)
		}
	}
	appendRecord(state.RecMigration, "running")
	s := New(core)
	for i, count := range []int{6, 8, 2} {
		id := state.FirstObjectID + uint64(i)
		chunks := make([]state.ChunkPlan, count)
		for j := range chunks {
			chunks[j] = state.ChunkPlan{Index: uint32(j), Length: state.ChunkSize}
		}
		appendRecord(state.RecUploadBegin, state.UploadBegin{UploadID: id, ObjectID: id, Key: strconv.Itoa(i),
			Size: uint64(count) * state.ChunkSize, Chunks: chunks})
		appendRecord(state.RecCommit, state.Commit{UploadID: id, ObjectID: id, Key: strconv.Itoa(i), Version: 1})
		err := s.Force(id)
		if count >= 6 {
			if reason := BlockedReason(core); reason != "placement_unavailable" {
				t.Fatalf("blocked reason: %v", reason)
			}
			if api, ok := err.(*cluster.APIError); !ok || api.Code != "MIGRATION_BLOCKED" || api.Status != 409 || s.forced[id] {
				t.Fatalf("%d chunks on two racks: %v, queued %v", count, err, s.forced[id])
			}
		} else {
			if reason := BlockedReason(core); reason != nil {
				t.Fatalf("short stripe available, reported block: %v", reason)
			}
			if err != nil || !s.forced[id] {
				t.Fatalf("short stripe: %v", err)
			}
			object, _ := core.State.Object(id)
			change, err := s.next(object, 1)
			if err != nil || change == nil || change.State != state.Encoding {
				t.Fatalf("short stripe did not enter encoding: %+v, %v", change, err)
			}
		}
	}
}
