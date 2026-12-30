// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package sweep

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"tidewater/meta/internal/chunkclient"
	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/config"
	"tidewater/meta/internal/state"
	"tidewater/meta/internal/wal"
)

func TestSweepDeletesOnlyUnreferencedContainers(t *testing.T) {
	const committed, open, abandoned, unknown = state.FirstObjectID, state.FirstObjectID + 1, state.FirstObjectID + 2, state.FirstObjectID + 3
	inventory := chunkclient.StorageInventory{Containers: []chunkclient.StoredContainer{
		{Kind: chunkclient.KindReplica, ObjectID: committed},
		{Kind: chunkclient.KindReplica, ObjectID: committed, ReplicaCycle: 7},
		{Kind: chunkclient.KindFragment, ObjectID: committed, Generation: 4, FragIndex: 8},
		{Kind: chunkclient.KindReplica, ObjectID: open},
		{Kind: chunkclient.KindReplica, ObjectID: abandoned},
		{Kind: chunkclient.KindReplica, ObjectID: unknown},
		{Bytes: 19},
	}}
	var deleted []string
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_ = json.NewEncoder(w).Encode(inventory)
			return
		}
		deleted = append(deleted, r.Method+" "+r.URL.RequestURI()+" "+r.Header.Get("x-tide-replica-cycle"))
		w.WriteHeader(http.StatusNoContent)
	}))
	defer node.Close()
	log, err := wal.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	inv := &config.Inventory{Nodes: []config.Node{{ID: "c01", Role: "chunk", URL: node.URL}},
		Config: map[string]int64{"garbage_deadline_s": 0, "upload_expiry_s": 60}}
	core := cluster.New(inv, config.Node{ID: "meta-a"}, state.New(), log)
	if !core.SetLease(1, time.Now().Add(time.Hour)) {
		t.Fatal("failed to acquire test lease")
	}
	for i, id := range []uint64{committed, open, abandoned} {
		begin := state.UploadBegin{UploadID: uint64(i + 1), ObjectID: id, Key: "k", Size: 1, Token: string(rune('a' + i)),
			Chunks: []state.ChunkPlan{{Index: 0, Length: 1, Replicas: []string{"c01"}}}}
		if id == open {
			begin.AtMS = time.Now().UnixMilli()
		}
		if _, err := core.Mutate(state.RecUploadBegin, func() (any, error) { return begin, nil }); err != nil {
			t.Fatal(err)
		}
	}
	commit := state.Commit{UploadID: 1, ObjectID: committed, Key: "k", Version: 1, Chunks: []state.ChunkSum{{Index: 0, CRC32C: "00000001"}}}
	if _, err := core.Mutate(state.RecCommit, func() (any, error) { return commit, nil }); err != nil {
		t.Fatal(err)
	}
	s := New(core)
	s.expireUploads()
	s.sweep(s.inventories())
	want := []string{
		"DELETE /v1/chunks/9223372036854775809/0 7",
		"DELETE /v1/fragments/9223372036854775809/0/8?generation=4 ",
		"DELETE /v1/chunks/9223372036854775811/0 0",
	}
	if !slices.Equal(deleted, want) {
		t.Fatalf("deleted %q, want %q", deleted, want)
	}
}
