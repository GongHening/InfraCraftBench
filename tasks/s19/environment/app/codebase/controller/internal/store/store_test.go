// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package store

import (
	"path/filepath"
	"testing"

	"heron/internal/spec"
)

func TestCreatePersistsAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	job, err := s.Create(spec.JobSpec{Name: "demo", MaxSteps: 4, MicroBatchSize: 4, SeqLen: 128})
	if err != nil {
		t.Fatal(err)
	}
	if job.State != Pending || len(job.ID) != 14 {
		t.Fatalf("unexpected job %+v", job)
	}
	if _, err := s.Update(job.ID, func(j *Job) error {
		j.State = Running
		j.Attempt = 1
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reopened.Get(job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != Running || got.Attempt != 1 || got.Spec.Name != "demo" {
		t.Fatalf("job not persisted: %+v", got)
	}
}

func TestUnknownJob(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "jobs.json"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get("j-000000000000"); err != ErrNotFound {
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
