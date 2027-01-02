// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"halyard/router/internal/billing"
	"halyard/router/internal/durable"
	"halyard/router/internal/route"
)

func openStore(t *testing.T, dir string, now time.Time) *unitStore {
	t.Helper()
	s, err := openUnits(dir, now)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// begin starts an attempt that the test expects to be admitted.
func begin(t *testing.T, s *unitStore, body string, now time.Time, attempt int) *unit {
	t.Helper()
	u, stored, got, ok := s.begin("unit", []byte(body), now)
	if !ok || stored != nil || got != attempt {
		t.Fatalf("attempt %d: ok %v, stored response %v, want attempt %d", got, ok, stored != nil, attempt)
	}
	return u
}

func TestCompletedUnitSurvivesRestart(t *testing.T) {
	dir, now := t.TempDir(), time.Now()
	before := openStore(t, dir, now)
	u := begin(t, before, "body", now, 1)
	if _, _, _, ok := before.begin("unit", []byte("body"), now); ok {
		t.Fatal("two attempts run at the same time")
	}
	want := &response{Header: http.Header{"X-Halyard-Release": {"sim-7b-v2"}}, Body: []byte("data: [DONE]\n\n"),
		Prompt: 32, Completion: 1}
	session := route.Binding{Session: "s", Release: "sim-7b-v2", Generation: 3, Seen: now}
	if err := before.complete(u, want, &session, billing.Usage{EventID: "e"}); err != nil {
		t.Fatal(err)
	}
	if _, stored, _, _ := before.begin("unit", []byte("body"), now); stored != want {
		t.Fatal("no stored response although the client may have seen its end")
	}

	after := openStore(t, dir, now)
	sessions, events := after.unfinished()
	if len(sessions) != 1 || sessions[0].Release != session.Release || sessions[0].Generation != 3 || !sessions[0].Seen.Equal(now) {
		t.Fatalf("restored sessions %+v", sessions)
	}
	if len(events) != 1 || events[0].event.EventID != "e" {
		t.Fatalf("restored events %+v", events)
	}
	last := now.Add(unitLifetime - time.Second)
	if _, _, _, ok := after.begin("unit", []byte("other"), last); ok {
		t.Fatal("another body was accepted under the key")
	}
	if _, stored, _, ok := after.begin("unit", []byte("body"), last); !ok || !reflect.DeepEqual(stored, want) {
		t.Fatalf("restored response %+v", stored)
	}
	begin(t, after, "other", now.Add(unitLifetime), 1)
}

func TestCutStreamsKeepTheirBodyAndSessions(t *testing.T) {
	dir, now := t.TempDir(), time.Now()
	s := openStore(t, dir, now)
	for i, session := range []string{"a", "b", "a"} {
		u := begin(t, s, "body", now, i+1)
		if err := s.announce(u, tuple{Release: "sim-7b-v2"}, &route.Binding{Session: session, Release: "sim-7b-v2", Seen: now}); err != nil {
			t.Fatal(err)
		}
		s = openStore(t, dir, now) // the router has crashed during the attempt
	}
	if _, _, _, ok := s.begin("unit", []byte("other"), now); ok {
		t.Fatal("another body was accepted under the key")
	}
	if sessions, events := s.unfinished(); len(sessions) != 2 || len(events) != 0 {
		t.Fatalf("restored sessions %+v and events %+v", sessions, events)
	}
}

func TestRefusedAttemptLeavesNothing(t *testing.T) {
	now := time.Now()
	s := openStore(t, t.TempDir(), now)
	s.end(begin(t, s, "refused", now, 1), false)
	if len(s.units) != 0 {
		t.Fatal("a refused request keeps its key")
	}
	begin(t, s, "corrected", now, 1)
}

func TestInterruptedAttemptKeepsItsNumber(t *testing.T) {
	dir, now := t.TempDir(), time.Now()
	s := openStore(t, dir, now)
	u := begin(t, s, "body", now, 1)
	if err := s.interrupt(u, billing.Usage{EventID: "first", Attempt: 1}); err != nil {
		t.Fatal(err)
	}
	s.end(u, true)
	s = openStore(t, dir, now)
	s.end(begin(t, s, "body", now, 2), false)
	begin(t, s, "body", now, 2)
}

func TestUnitWaitsForTheLedger(t *testing.T) {
	dir, now := t.TempDir(), time.Now()
	s := openStore(t, dir, now)
	u := begin(t, s, "body", now, 1)
	if err := s.complete(u, &response{}, nil, billing.Usage{EventID: "e"}); err != nil {
		t.Fatal(err)
	}
	s.end(u, true)

	later := now.Add(2 * unitLifetime)
	s = openStore(t, dir, later)
	_, events := s.unfinished()
	if len(events) != 1 {
		t.Fatal("an expired unit lost its usage event")
	}
	if err := s.answered(events[0].unit, "e"); err != nil {
		t.Fatal(err)
	}
	if _, events := openStore(t, dir, now).unfinished(); len(events) != 0 {
		t.Fatal("an answered event came back")
	}
	openStore(t, dir, later)
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatalf("an expired unit left %v (%v)", files, err)
	}
}

func TestDamagedFilesAreSkipped(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"damaged", "cut" + durable.Partial} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(`{"Attempt":`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if s := openStore(t, dir, time.Now()); len(s.units) != 0 {
		t.Fatalf("restored %d units", len(s.units))
	}
	if _, err := os.Stat(filepath.Join(dir, "cut"+durable.Partial)); !os.IsNotExist(err) {
		t.Fatal("an unfinished file is still there")
	}
}
