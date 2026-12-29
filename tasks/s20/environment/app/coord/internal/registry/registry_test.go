// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package registry

import (
	"testing"
	"time"
)

func TestExpiryAndReregistration(t *testing.T) {
	clock := time.Unix(1000, 0)
	r := New(60 * time.Second)
	r.now = func() time.Time { return clock }
	r.Register("data-1", "http://h1:7410", "wren-tok-v2", 4)
	r.Register("data-0", "http://h0:7410", "wren-tok-v2", 4)
	clock = clock.Add(30 * time.Second)
	if !r.Heartbeat("data-0", 10) {
		t.Fatal("live worker rejected")
	}
	clock = clock.Add(45 * time.Second)
	lost := r.Expire()
	if len(lost) != 1 || lost[0] != "data-1" {
		t.Fatalf("expected data-1 lost, got %v", lost)
	}
	if r.Heartbeat("data-1", 0) {
		t.Fatal("lost worker heartbeat accepted")
	}
	r.Register("data-1", "http://h1:7410", "wren-tok-v2", 4)
	if r.Up() != 2 {
		t.Fatalf("expected two live workers, got %d", r.Up())
	}
	snapshot := r.Snapshot()
	if snapshot[0].ID != "data-0" || snapshot[1].State != StateUp {
		t.Fatalf("unexpected snapshot %+v", snapshot)
	}
	if r.ServedTotal() != 10 {
		t.Fatalf("served total %d", r.ServedTotal())
	}
}
