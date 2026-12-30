// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package cluster

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"tidewater/meta/internal/config"
	"tidewater/meta/internal/state"
	"tidewater/meta/internal/wal"
)

func newCore(t *testing.T) *Core {
	t.Helper()
	log, err := wal.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { log.Close() })
	return New(&config.Inventory{}, config.Node{ID: "meta-a"}, state.New(), log)
}

func TestUnconfirmedRecordStaysHiddenUntilConfirmed(t *testing.T) {
	core := newCore(t)
	confirmed := true
	core.AwaitReplication = func(uint64) error {
		if confirmed {
			return nil
		}
		return ErrNotPrimary
	}
	until := time.Now().Add(time.Hour)
	if err := core.Promote(1, until); err != nil {
		t.Fatal(err)
	}
	tombstone := func() (any, error) { return state.Delete{Key: "k", Version: 1}, nil }
	confirmed = false
	if _, err := core.Mutate(state.RecDelete, tombstone); !errors.Is(err, ErrUncertain) || errors.Is(err, ErrNotPrimary) {
		t.Fatalf("an unconfirmed mutation returned %v", err)
	}
	last := core.Log.LastLSN()
	if _, err := core.Mutate(state.RecDelete, tombstone); !errors.Is(err, ErrNotPrimary) || core.Log.LastLSN() != last {
		t.Fatalf("a mutation was logged behind an unconfirmed one: %v", err)
	}
	if core.Promote(2, until) == nil || core.IsPrimary() {
		t.Fatal("became primary with an unconfirmed log")
	}
	if _, exists := core.State.Key("k"); exists {
		t.Fatal("an unconfirmed record is visible")
	}
	confirmed = true
	if err := core.Promote(3, until); err != nil {
		t.Fatal(err)
	}
	if entry, exists := core.State.Key("k"); !exists || entry.Version != 1 {
		t.Fatalf("the confirmed record is missing: %+v", entry)
	}
}

func TestExpiredLeaseEndsTheRole(t *testing.T) {
	core := newCore(t)
	if err := core.Promote(1, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	core.leaseUntil = time.Now().Add(-time.Millisecond)
	if role, epoch, primary := core.Role(); role != "standby" || epoch != 1 || primary != "" {
		t.Fatalf("role is %s at epoch %d with primary %q", role, epoch, primary)
	}
	if core.SetLease(1, time.Now().Add(-time.Millisecond)) || core.HoldsLease() {
		t.Fatal("a grant that ran out was accepted")
	}
}

func TestStandbyStopsAtUnknownRecord(t *testing.T) {
	core := newCore(t)
	body := json.RawMessage(`{"key": "k", "version": "1"}`)
	records := []wal.Record{{LSN: 1, Type: state.RecDelete, Body: body}, {LSN: 2, Type: 99, Body: body}, {LSN: 3, Type: state.RecDelete, Body: body}}
	if err := core.Replicate(4, "meta-b", records); !errors.Is(err, ErrUnknownRecord) {
		t.Fatalf("Replicate returned %v", err)
	}
	if core.Log.LastLSN() != 1 || core.State.Applied() != 1 {
		t.Fatalf("stored %d and applied %d records", core.Log.LastLSN(), core.State.Applied())
	}
	if role, epoch, primary := core.Role(); role != "standby" || epoch != 4 || primary != "meta-b" {
		t.Fatalf("role is %s at epoch %d with primary %q", role, epoch, primary)
	}
	if core.Replicate(3, "meta-a", nil) == nil {
		t.Fatal("followed the primary of an earlier epoch")
	}
}
