// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package witness

import (
	"net/http"
	"testing"
	"time"
)

func TestLeaseRejectsOutOfSyncMemberAfterRestart(t *testing.T) {
	dir := t.TempDir()
	w, err := NewServer(dir)
	if err != nil {
		t.Fatal(err)
	}
	if status, _ := w.acquire(Request{Node: "a", Epoch: 1, TTLms: 10000}); status != http.StatusOK {
		t.Fatalf("initial grant returned %d", status)
	}
	peer := "b"
	if status, _ := w.acquire(Request{Node: "a", Epoch: 1, TTLms: 10000, OutOfSync: &peer}); status != http.StatusOK {
		t.Fatalf("recording unsynchronized standby returned %d", status)
	}
	w.cur.Expires = time.Now().Add(-time.Second).UnixMilli()
	if err := w.persist(w.cur); err != nil {
		t.Fatal(err)
	}
	w, err = NewServer(dir)
	if err != nil {
		t.Fatal(err)
	}
	if status, _ := w.acquire(Request{Node: "b", Epoch: 2, TTLms: 10000}); status != http.StatusConflict {
		t.Fatalf("out-of-sync member obtained lease: %d", status)
	}
	if status, _ := w.acquire(Request{Node: "a", Epoch: 1, TTLms: 10000}); status != http.StatusConflict {
		t.Fatalf("expired epoch was renewed: %d", status)
	}
	if status, _ := w.acquire(Request{Node: "a", Epoch: 2, TTLms: 10000}); status != http.StatusOK {
		t.Fatalf("in-sync member could not acquire higher epoch: %d", status)
	}
}

func TestLeaseNeedsECSupportWhileECStateExists(t *testing.T) {
	w, err := NewServer(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	exists, features := true, []string{featureEC}
	if status, _ := w.acquire(Request{Node: "a", Epoch: 1, TTLms: 10000, Features: features}); status != http.StatusOK {
		t.Fatalf("initial grant returned %d", status)
	}
	if status, _ := w.acquire(Request{Node: "a", Epoch: 1, TTLms: 10000, Features: features, ECState: &exists}); status != http.StatusOK {
		t.Fatalf("recording EC state returned %d", status)
	}
	w.cur.Expires = time.Now().Add(-time.Second).UnixMilli()
	if status, _ := w.acquire(Request{Node: "b", Epoch: 2, TTLms: 10000}); status != http.StatusConflict {
		t.Fatalf("a 1.4 member obtained the lease: %d", status)
	}
	if status, _ := w.acquire(Request{Node: "b", Epoch: 2, TTLms: 10000, Features: features}); status != http.StatusOK {
		t.Fatalf("a capable member was refused: %d", status)
	}
}

func TestDelayedRequestDoesNotUndoLaterOne(t *testing.T) {
	w, err := NewServer(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	none, peer := "", "b"
	for _, step := range []struct {
		serial    uint64
		outOfSync *string
		want      int
	}{{1, nil, http.StatusOK}, {3, &peer, http.StatusOK}, {2, &none, http.StatusConflict}} {
		status, _ := w.acquire(Request{Node: "a", Epoch: 1, TTLms: 10000, Serial: step.serial, OutOfSync: step.outOfSync})
		if status != step.want {
			t.Fatalf("request %d returned %d, want %d", step.serial, status, step.want)
		}
	}
	if w.cur.OutOfSync != peer {
		t.Fatal("a delayed request readmitted the standby")
	}
}
