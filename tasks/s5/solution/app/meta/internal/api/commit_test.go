// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"tidewater/meta/internal/chunkclient"
	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/config"
	"tidewater/meta/internal/state"
	"tidewater/meta/internal/wal"
)

func TestOverwriteChecksStoredManifest(t *testing.T) {
	const id = state.FirstObjectID
	inventory := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/down/internal/v1/storage_inventory" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		rows := []chunkclient.StoredContainer{
			{ObjectID: id, Kind: 1, Bytes: 10, CRC32C: "12345678"},
			{ObjectID: id + 1, Kind: 1, Bytes: 10, CRC32C: "87654321"},
			{ObjectID: id + 2, Kind: 2, Bytes: 10, CRC32C: "87654321"},
		}
		_ = json.NewEncoder(w).Encode(chunkclient.StorageInventory{Containers: rows})
	}))
	defer inventory.Close()
	log, err := wal.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	inv := &config.Inventory{}
	nodes := []string{"a", "b", "down"}
	for _, node := range nodes {
		inv.Nodes = append(inv.Nodes, config.Node{ID: node, URL: inventory.URL + "/" + node, Role: "chunk", Rack: node})
	}
	core := cluster.New(inv, config.Node{ID: "meta"}, state.New(), log)
	if err := core.Promote(1, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	h := New(core, nil, nil)
	for i := uint64(0); i < 3; i++ {
		_, err := core.Mutate(state.RecUploadBegin, func() (any, error) {
			return state.UploadBegin{UploadID: i + 1, ObjectID: id + i, Key: "k", Size: 10,
				Chunks: []state.ChunkPlan{{Length: 10, Replicas: nodes}}}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	commit := func(upload, crc string, want int, version uint64) {
		t.Helper()
		req := httptest.NewRequest("POST", "/v1/uploads/"+upload+"/commit",
			strings.NewReader(`{"chunks":[{"index":0,"crc32c":"`+crc+`"}]}`))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		var got map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != want ||
			want == 409 && (got["code"] != "UPLOAD_INCOMPLETE" || got["definite"] != true || got["retryable"] != false) {
			t.Fatalf("commit %s: HTTP %d %s", upload, w.Code, w.Body.String())
		}
		obj, v := core.State.Current("k")
		if obj == nil || v != version || obj.ID != id+version-1 || want == 200 && got["version"] != u64(version) {
			t.Fatalf("unexpected current object %+v, version %d, reply %v", obj, v, got)
		}
	}
	receipt := func(upload uint64, crc string, holders []string, want int) {
		t.Helper()
		body, err := json.Marshal(state.ChunkStored{UploadID: upload, ObjectID: id + upload - 1,
			Size: 10, Nodes: holders, CRC32C: crc})
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/internal/v1/chunk-stored", bytes.NewReader(body)))
		if w.Code != want {
			t.Fatalf("receipt for upload %d: HTTP %d %s", upload, w.Code, w.Body.String())
		}
	}
	receipt(1, "12345678", nodes, 204)
	commit("1", "12345678", 200, 1)
	receipt(2, "87654321", nodes[:2], 400)
	commit("2", "87654321", 503, 1)
	commit("2", "12345678", 409, 1)
	commit("3", "87654321", 409, 1)
	receipt(2, "87654321", nodes, 204)
	receipt(2, "12345678", nodes, 400)
	receipt(2, "87654321", nodes, 204)
	if err := core.State.Reset(log); err != nil {
		t.Fatal(err)
	}
	inventory.Close()
	commit("2", "12345678", 409, 1)
	commit("2", "87654321", 200, 2)
	commit("2", "87654321", 200, 2)
	commit("3", "87654321", 503, 2)
}
