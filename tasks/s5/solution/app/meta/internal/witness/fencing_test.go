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
	if status, _ := w.acquire(request{Node: "a", Epoch: 1, TTLms: 10000}); status != http.StatusOK {
		t.Fatalf("initial grant returned %d", status)
	}
	peer := "b"
	if status, _ := w.acquire(request{Node: "a", Epoch: 1, TTLms: 10000, OutOfSync: &peer}); status != http.StatusOK {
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
	if status, _ := w.acquire(request{Node: "b", Epoch: 2, TTLms: 10000}); status != http.StatusConflict {
		t.Fatalf("out-of-sync member obtained lease: %d", status)
	}
	if status, _ := w.acquire(request{Node: "a", Epoch: 1, TTLms: 10000}); status != http.StatusConflict {
		t.Fatalf("expired epoch was renewed: %d", status)
	}
	if status, _ := w.acquire(request{Node: "a", Epoch: 2, TTLms: 10000}); status != http.StatusOK {
		t.Fatalf("in-sync member could not acquire higher epoch: %d", status)
	}
}
