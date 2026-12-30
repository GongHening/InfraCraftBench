// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCheckpointBeforeMissingDone(t *testing.T) {
	var u Unit
	if !u.checkpointToken(Event{Index: 0, TokenID: 42}, 0) {
		t.Fatal("first token rejected")
	}
	var last Event
	if err := json.Unmarshal([]byte(`{"kind":"token","token_id":7,"index":1,"final":true,"content":""}`), &last); err != nil {
		t.Fatal(err)
	}
	if !u.checkpointToken(last, 0) || len(u.Checkpoint) != 1 || u.Checkpoint[0] != 42 {
		t.Fatal("terminal token must never be included in prefill")
	}
	if u.checkpointToken(Event{Index: 0, TokenID: 9}, 1) {
		t.Fatal("changed prefix accepted on resume")
	}
	if !u.checkpointToken(Event{Index: 0, TokenID: 42}, 1) || !u.checkpointToken(last, 1) {
		t.Fatal("failed to restore prefix and reproduce the last token")
	}
}

func TestUnitLock(t *testing.T) {
	s := fleet(t, "only")
	unlock, err := s.lockUnit(context.Background(), "unit")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := s.lockUnit(ctx, "unit"); err == nil {
		t.Fatal("two calls hold the unit")
	}
	next := make(chan func())
	go func() {
		unlock, _ := s.lockUnit(context.Background(), "unit")
		next <- unlock
	}()
	unlock()
	(<-next)()
	if len(s.units) != 0 {
		t.Fatal("an unused lock was kept")
	}
}

func TestExpiredUnitsAreRemoved(t *testing.T) {
	s := fleet(t, "only")
	for name, age := range map[string]time.Duration{"old": unitPeriod + time.Minute, "new": unitPeriod - time.Minute} {
		if err := s.save(name, &Unit{ID: name}); err != nil {
			t.Fatal(err)
		}
		written := time.Now().Add(-age)
		if err := os.Chtimes(s.unitFile(name), written, written); err != nil {
			t.Fatal(err)
		}
	}
	go s.expireUnits()
	for until := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, err := os.Stat(s.unitFile("old")); os.IsNotExist(err) {
			break
		}
		if time.Now().After(until) {
			t.Fatal("the old unit was kept")
		}
	}
	if _, err := os.Stat(s.unitFile("new")); err != nil {
		t.Fatal(err)
	}
}

func TestOutboxWaitsForConfirmation(t *testing.T) {
	reply := http.StatusInternalServerError
	var bodies []string
	billing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(body))
		w.WriteHeader(reply)
	}))
	s := fleet(t, "only")
	s.cfg.Billing = billing.URL
	if err := s.charge(&Unit{Tenant: "a", Key: "k", Admitted: 5}, 3, 7); err != nil {
		t.Fatal(err)
	}
	if s.flushOutbox() {
		t.Fatal("a refused record counts as delivered")
	}
	reply = http.StatusOK
	if !s.flushOutbox() {
		t.Fatal("a confirmed record was kept")
	}
	if len(bodies) != 2 || bodies[0] != bodies[1] {
		t.Fatalf("the repeated record differs: %q", bodies)
	}
	billing.Close()
	if err := s.charge(&Unit{Tenant: "a", Key: "l", Admitted: 6}, 3, 7); err != nil {
		t.Fatal(err)
	}
	if s.flushOutbox() {
		t.Fatal("an unreachable service confirmed a record")
	}
	if left, _ := filepath.Glob(filepath.Join(s.data, "outbox", "*.json")); len(left) != 1 {
		t.Fatalf("outbox holds %v", left)
	}
}
