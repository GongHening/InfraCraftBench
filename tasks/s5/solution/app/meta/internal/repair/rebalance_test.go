// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package repair

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"tidewater/meta/internal/chunkclient"
	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/config"
	"tidewater/meta/internal/state"
	"tidewater/meta/internal/wal"
)

func TestRackRecoveryGrace(t *testing.T) {
	m := &Monitor{}
	now := time.Unix(100, 0)
	if m.readyToMove(3, now) || m.readyToMove(3, now.Add(59*time.Second)) {
		t.Fatal("moved during the grace period")
	}
	if m.readyToMove(2, now.Add(time.Minute)) || m.readyToMove(3, now.Add(2*time.Minute)) {
		t.Fatal("a second outage did not restart the grace period")
	}
	if !m.readyToMove(3, now.Add(3*time.Minute)) {
		t.Fatal("recovery never became eligible")
	}
}

func TestRackMoveRetriesAndReplays(t *testing.T) {
	var accept atomic.Bool
	coordinator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req chunkclient.RepairRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		if r.URL.Path != "/internal/v1/repair" || r.Header.Get("x-tide-meta-epoch") != "7" ||
			req.Target.Node != "c2" || req.Target.URL != "http://c2/peer" || req.Class != "repair" || req.ReplicaCycle != 0 {
			t.Errorf("wrong move request: %+v", req)
		}
		if !accept.Load() {
			w.WriteHeader(503)
		}
	}))
	defer coordinator.Close()

	log, err := wal.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	inv := &config.Inventory{}
	for _, id := range []string{"a1", "a2", "b1", "c1", "c2"} {
		inv.Nodes = append(inv.Nodes, config.Node{ID: id, Rack: id[:1], Role: "chunk",
			URL: coordinator.URL, PeerURL: "http://" + id + "/peer"})
	}
	st := state.New()
	core := cluster.New(inv, config.Node{ID: "meta"}, st, log)
	core.Started = time.Now().Add(-time.Minute)
	if !core.SetLease(7, time.Now().Add(time.Minute)) {
		t.Fatal("failed to acquire test lease")
	}
	m := New(core)
	id := state.FirstObjectID
	original := []string{"a1", "b1", "a2"}
	for _, node := range original {
		core.NoteHeartbeat(node, 0)
	}
	appendRecord := func(typ uint32, body any) {
		t.Helper()
		if _, err := core.Mutate(typ, func() (any, error) { return body, nil }); err != nil {
			t.Fatal(err)
		}
	}
	appendRecord(state.RecUploadBegin, state.UploadBegin{UploadID: 1, ObjectID: id, Key: "k", Size: 12,
		Chunks: []state.ChunkPlan{{Index: 0, Length: 12, Replicas: original}}})
	appendRecord(state.RecCommit, state.Commit{UploadID: 1, ObjectID: id, Key: "k", Version: 1,
		Chunks: []state.ChunkSum{{Index: 0, CRC32C: "00000001"}}})
	obj, _ := st.Object(id)
	if m.nextMove(obj) != nil {
		t.Fatal("chose a destination while the third rack was down")
	}
	core.NoteHeartbeat("c1", 100)
	core.NoteHeartbeat("c2", 0)
	m.rebalance(obj, 7)
	if err := st.Reset(log); err != nil {
		t.Fatal(err)
	}
	pending, _ := st.Object(id)
	if pending.PendingMove == nil || pending.PendingMove.Target != "c2" ||
		!slices.Equal(pending.Chunks[0].Replicas, original) || pending.ReplicaReclaimLSN != 0 {
		t.Fatalf("failed copy changed the active placement or lost the plan: %+v", pending)
	}

	// Changing usage must not redirect a retry after a lost response.
	core.NoteHeartbeat("c2", 200)
	accept.Store(true)
	m.rebalance(pending, 7)
	if err := st.Reset(log); err != nil {
		t.Fatal(err)
	}
	moved, _ := st.Object(id)
	if moved.PendingMove != nil || moved.LayoutEpoch <= pending.LayoutEpoch ||
		!slices.Equal(moved.Chunks[0].Replicas, []string{"a1", "b1", "c2"}) ||
		moved.ReplicaReclaimLSN != log.LastLSN() || moved.RetiredCycle != obj.ReplicaCycle ||
		len(moved.RetiredReplicas) != 1 || !slices.Equal(moved.RetiredReplicas[0], []string{"a2"}) {
		t.Fatalf("move and retirement did not replay together: %+v", moved)
	}
	if m.nextMove(moved) != nil {
		t.Fatal("moved a healthy three-rack chunk")
	}
}
