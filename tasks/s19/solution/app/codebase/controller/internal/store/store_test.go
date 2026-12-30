// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package store

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"heron/internal/spec"
)

func open(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func create(t *testing.T, s *Store, name string) Job {
	t.Helper()
	job, err := s.Create(spec.JobSpec{Name: name, Seed: 1<<63 - 1, MaxSteps: 4, MicroBatchSize: 4, SeqLen: 128})
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func TestTransitionsSurviveReopen(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	first, second := create(t, s, "first"), create(t, s, "second")
	if first.State != Pending || len(first.ID) != 14 {
		t.Fatalf("unexpected job %+v", first)
	}
	if _, err := s.Change(first.ID, func(tx *Tx) {
		tx.State = Running
		tx.Attempt = 1
		tx.Incident = &Incident{Type: "worker_failed", Stage: 2}
		tx.Record("a1", "worker_failed", map[string]any{"stage": 2})
	}); err != nil {
		t.Fatal(err)
	}

	s = open(t, dir)
	jobs := s.List()
	if len(jobs) != 2 || jobs[0].ID != first.ID || jobs[1].ID != second.ID {
		t.Fatalf("submission order lost: %+v", jobs)
	}
	got := jobs[0]
	if got.State != Running || got.Attempt != 1 || got.Incident == nil || got.Incident.Stage != 2 || got.Spec != first.Spec {
		t.Fatalf("job not restored: %+v", got)
	}
	history := s.Events(first.ID)
	if len(history) != 2 || history[0].Type != "job_submitted" || history[0].AttemptID != nil {
		t.Fatalf("unexpected history %+v", history)
	}
	if last := history[1]; last.Seq != 2 || *last.AttemptID != "a1" || last.Int("stage") != 2 {
		t.Fatalf("unexpected event %+v", last)
	}
}

// A crash while a line is written leaves only its beginning in the file.
func TestTornTransitionNeverHappened(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	job := create(t, s, "demo")
	path := filepath.Join(dir, job.ID+journalSuffix)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Change(job.ID, func(tx *Tx) {
		tx.State = Cancelled
		tx.Record("", "job_cancelled", map[string]any{})
	}); err != nil {
		t.Fatal(err)
	}
	whole, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, size := range []int{len(before) + 1, len(whole) - 1} {
		if err := os.WriteFile(path, whole[:size], 0o644); err != nil {
			t.Fatal(err)
		}
		s = open(t, dir)
		if got, err := s.Get(job.ID); err != nil || got.State != Pending || len(s.Events(job.ID)) != 1 {
			t.Fatalf("%d bytes: %+v %v", size, got, err)
		}
		if _, err := s.Change(job.ID, func(tx *Tx) {
			tx.State = Running
			tx.Record("a1", "attempt_started", map[string]any{})
		}); err != nil {
			t.Fatal(err)
		}
		s = open(t, dir)
		if got, _ := s.Get(job.ID); got.State != Running || len(s.Events(job.ID)) != 2 {
			t.Fatalf("%d bytes: transition after the torn one lost: %+v", size, got)
		}
	}
}

func TestFailedWriteChangesNothing(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	job := create(t, s, "demo")
	if err := os.Remove(filepath.Join(dir, job.ID+journalSuffix)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Change(job.ID, func(tx *Tx) { tx.State = Running }); err == nil {
		t.Fatal("a transition that could not be stored was reported as done")
	}
	if got, _ := s.Get(job.ID); got.State != Pending {
		t.Fatalf("state %s was never stored", got.State)
	}
}

func TestUnknownJob(t *testing.T) {
	s := open(t, t.TempDir())
	if _, err := s.Get("j-000000000000"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestTerminalStates(t *testing.T) {
	for _, st := range []State{Succeeded, Failed, Cancelled} {
		if !st.Terminal() {
			t.Errorf("%s should be terminal", st)
		}
	}
	if Running.Terminal() || Pending.Terminal() {
		t.Error("active states reported terminal")
	}
}
