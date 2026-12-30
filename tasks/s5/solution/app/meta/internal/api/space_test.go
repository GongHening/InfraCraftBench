// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"tidewater/meta/internal/chunkclient"
	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/config"
	"tidewater/meta/internal/state"
	"tidewater/meta/internal/wal"
)

func TestSpaceReportReconcilesObservedStorage(t *testing.T) {
	st := state.New()
	var lsn uint64
	apply := func(typ uint32, value any) {
		t.Helper()
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		lsn++
		if err := st.Apply(wal.Record{LSN: lsn, Type: typ, Body: raw}); err != nil {
			t.Fatal(err)
		}
	}
	const id = state.FirstObjectID
	const size = 12345
	apply(state.RecUploadBegin, state.UploadBegin{
		UploadID: 1, ObjectID: id, Key: "tail", Size: size,
		Chunks: []state.ChunkPlan{{Index: 0, Length: size, Replicas: []string{"c01"}}},
	})
	apply(state.RecCommit, state.Commit{
		UploadID: 1, ObjectID: id, Key: "tail", Version: 1,
		Chunks: []state.ChunkSum{{Index: 0, CRC32C: "00000001"}},
	})
	apply(state.RecLayoutSet, state.LayoutSet{ObjectID: id, State: state.Encoding,
		Stripes: []state.StripeSet{{Index: 0, Generation: 1, Nodes: []string{"c01"}}},
	})
	apply(state.RecLayoutSet, state.LayoutSet{ObjectID: id, State: state.ECDurable})
	apply(state.RecLayoutSet, state.LayoutSet{ObjectID: id, State: state.ReplicasReclaimed})
	inventory := chunkclient.StorageInventory{Quarantine: 37, Containers: []chunkclient.StoredContainer{
		{Kind: 1, ObjectID: id, Bytes: size, CRC32C: "00000001"},
		{Kind: 2, ObjectID: id, Bytes: size, CRC32C: "00000001", Generation: 1},
		{Kind: 2, ObjectID: id, Bytes: size, CRC32C: "00000001", Generation: 2},
		{Bytes: 19},
	}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/internal/v1/storage_inventory" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(inventory)
	}))
	defer srv.Close()
	inv := &config.Inventory{Nodes: []config.Node{{ID: "c01", Role: "chunk", URL: srv.URL}}}
	h := &Handler{core: &cluster.Core{Inv: inv, State: st, Chunks: chunkclient.New(inv)}}
	rows, logical, err := h.spaceReport(context.Background())
	want := spaceRow{ID: "c01", FragmentBytes: size, PendingReclaim: size, GarbageBytes: size + 19,
		Quarantine: 37, PhysicalBytes: 3*size + 19 + 37}
	if err != nil || logical != size || len(rows) != 1 || rows[0] != want {
		t.Fatalf("spaceReport = (%+v, %d, %v), want (%+v, %d, nil)", rows, logical, err, want, size)
	}
}
