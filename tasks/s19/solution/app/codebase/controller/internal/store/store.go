// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package store keeps the controller's job table in a JSON file.
package store

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"heron/internal/spec"
)

// State is a job lifecycle state.
type State string

// Job states.
const (
	Pending   State = "PENDING"
	Running   State = "RUNNING"
	Succeeded State = "SUCCEEDED"
	Failed    State = "FAILED"
	Cancelled State = "CANCELLED"
)

// Terminal reports whether no further transition is possible.
func (s State) Terminal() bool {
	return s == Succeeded || s == Failed || s == Cancelled
}

// Job is one submitted training job.
type Job struct {
	ID            string            `json:"job_id"`
	Spec          spec.JobSpec      `json:"spec"`
	State         State             `json:"state"`
	Attempt       int               `json:"attempt"`
	AttemptID     string            `json:"attempt_id,omitempty"`
	LaunchTimes   []int64           `json:"launch_times,omitempty"`
	Incident      string            `json:"incident,omitempty"`
	ReplacedPID   int               `json:"replaced_pid,omitempty"`
	ReplayStep    int               `json:"replay_step,omitempty"`
	CauseStage    int               `json:"cause_stage"`
	NotBefore     int64             `json:"not_before,omitempty"`
	Chain         int               `json:"chain,omitempty"`
	Restarts      int               `json:"restarts"`
	FailureReason string            `json:"failure_reason,omitempty"`
	Placement     map[string]string `json:"placement,omitempty"`
	StagesDone    []int             `json:"stages_done,omitempty"`
	CreatedUnixMs int64             `json:"created_unix_ms"`
	UpdatedUnixMs int64             `json:"updated_unix_ms"`
}

// ErrNotFound is returned for unknown job IDs.
var ErrNotFound = errors.New("job not found")

func (j *Job) clone() Job {
	c := *j
	if j.Placement != nil {
		c.Placement = make(map[string]string, len(j.Placement))
		for k, v := range j.Placement {
			c.Placement[k] = v
		}
	}
	c.LaunchTimes = append([]int64(nil), j.LaunchTimes...)
	c.StagesDone = append([]int(nil), j.StagesDone...)
	return c
}

// StageDone reports whether the stage finished successfully in this attempt.
func (j *Job) StageDone(stage int) bool {
	for _, s := range j.StagesDone {
		if s == stage {
			return true
		}
	}
	return false
}

// Store is a mutex-protected job table persisted after every change.
type Store struct {
	mu   sync.Mutex
	path string
	jobs []*Job
	byID map[string]*Job
}

// Open loads the store from path, or starts empty when the file is absent.
func Open(path string) (*Store, error) {
	s := &Store{path: path, byID: map[string]*Job{}}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	var jobs []*Job
	if err := json.Unmarshal(data, &jobs); err != nil {
		return nil, fmt.Errorf("corrupt job store %s: %w", path, err)
	}
	for _, j := range jobs {
		s.jobs = append(s.jobs, j)
		s.byID[j.ID] = j
	}
	return s, nil
}

func newID() (string, error) {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "j-" + hex.EncodeToString(b[:]), nil
}

func nowMs() int64 {
	return time.Now().UnixMilli()
}

// Create stores a new PENDING job.
func (s *Store) Create(sp spec.JobSpec) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id, err := newID()
	if err != nil {
		return Job{}, err
	}
	now := nowMs()
	j := &Job{ID: id, Spec: sp, State: Pending, CreatedUnixMs: now, UpdatedUnixMs: now}
	s.jobs = append(s.jobs, j)
	s.byID[id] = j
	if err := s.saveLocked(); err != nil {
		return Job{}, err
	}
	return j.clone(), nil
}

// Get returns a copy of the job.
func (s *Store) Get(id string) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.byID[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	return j.clone(), nil
}

// List returns copies of all jobs in creation order.
func (s *Store) List() []Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Job, 0, len(s.jobs))
	for _, j := range s.jobs {
		out = append(out, j.clone())
	}
	return out
}

// Update applies fn to the stored job and persists the table.
func (s *Store) Update(id string, fn func(*Job) error) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.byID[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	if err := fn(j); err != nil {
		return j.clone(), err
	}
	j.UpdatedUnixMs = nowMs()
	if err := s.saveLocked(); err != nil {
		return Job{}, err
	}
	return j.clone(), nil
}

func (s *Store) saveLocked() error {
	data, err := json.MarshalIndent(s.jobs, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}
