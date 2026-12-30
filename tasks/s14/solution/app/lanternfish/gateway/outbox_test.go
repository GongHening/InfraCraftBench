// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func openOutbox(t *testing.T, path string, store func([]byte) error) *Outbox {
	t.Helper()
	outbox, err := OpenOutbox(path, store, NewMetrics("c1"))
	if err != nil {
		t.Fatal(err)
	}
	return outbox
}

func waitUntilEmpty(t *testing.T, outbox *Outbox) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); outbox.Pending() > 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d events are still pending", outbox.Pending())
		}
	}
	left, err := os.ReadDir(outbox.directory.Name())
	if err != nil || len(left) > 0 {
		t.Fatalf("files %v, error %v", left, err)
	}
}

func TestEventsSurviveARestartAndFailedReports(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage")
	stopped := openOutbox(t, path, nil)
	for _, event := range []string{"1", "2"} {
		if err := stopped.Add(event, []byte(event)); err != nil {
			t.Fatal(err)
		}
	}
	reports := make(chan string, 10)
	outages := 1
	outbox := openOutbox(t, path, func(event []byte) error {
		reports <- string(event)
		if outages > 0 {
			outages--
			return errors.New("the answer was lost")
		}
		return nil
	})
	go outbox.Deliver()
	waitUntilEmpty(t, outbox)
	first, second, third := <-reports, <-reports, <-reports
	if first == second || third != first || len(reports) > 0 {
		t.Fatalf("reports %s, %s, %s and %d more", first, second, third, len(reports))
	}
}

func TestIncompleteEventIsDropped(t *testing.T) {
	path := t.TempDir()
	if err := os.WriteFile(filepath.Join(path, "torn"), []byte(`{"event_id":"to`), 0o600); err != nil {
		t.Fatal(err)
	}
	outbox := openOutbox(t, path, func(event []byte) error {
		t.Errorf("reported %s", event)
		return nil
	})
	go outbox.Deliver()
	waitUntilEmpty(t, outbox)
}
