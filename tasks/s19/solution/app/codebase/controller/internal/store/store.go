// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package store keeps every job with its event history in one append-only
// journal per job.
//
// A line of a journal holds the job after a transition and the events that
// announce it. Both become durable at once, so a controller that is killed at
// any point finds neither a transition without its events nor an event of a
// transition that never happened.
package store

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"

	"heron/internal/events"
	"heron/internal/spec"
)

// Stages is the number of pipeline stages of every job.
const Stages = 4

const journalSuffix = ".journal"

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

// Incident is the open failure of a job's current attempt.
type Incident struct {
	Type  string `json:"type"`           // worker_failed or hang_detected
	Stage int    `json:"stage"`          // stage that died, froze or reported the stall
	Link  []int  `json:"link,omitempty"` // the two stages of a stalled link
	// Replace starts only Stage again and redoes Step in the same attempt.
	// Every other incident ends the attempt.
	Replace bool `json:"replace,omitempty"`
	Step    int  `json:"step,omitempty"`
}

// Job is one submitted training job.
type Job struct {
	ID    string       `json:"job_id"`
	Order int          `json:"order"` // position in submission order
	Spec  spec.JobSpec `json:"spec"`
	State State        `json:"state"`

	Attempt     int            `json:"attempt"`
	AttemptID   string         `json:"attempt_id,omitempty"`
	Nodes       [Stages]string `json:"nodes"`       // worker of each stage
	Incarnation [Stages]int    `json:"incarnation"` // 1 for a stage that is replaced within the attempt
	Done        [Stages]bool   `json:"done"`        // stages that completed the job
	Incident    *Incident      `json:"incident,omitempty"`
	// NotBefore is set, in Unix ms, once no process of the attempt is left. It
	// is the earliest start of the next attempt.
	NotBefore int64   `json:"not_before,omitempty"`
	Launches  []int64 `json:"launches,omitempty"` // start of every attempt, Unix ms
	Chain     int     `json:"chain,omitempty"`    // automatic launches since the last steady attempt

	CancelRequested bool   `json:"cancel_requested,omitempty"`
	FailureReason   string `json:"failure_reason,omitempty"`
	CreatedUnixMs   int64  `json:"created_unix_ms"`
	UpdatedUnixMs   int64  `json:"updated_unix_ms"`
}

// Fenced reports whether every process of the current attempt is gone for good.
func (j Job) Fenced() bool {
	return j.NotBefore != 0
}

// Replaced reports whether a stage of the current attempt has a second incarnation.
func (j Job) Replaced() bool {
	return j.Incarnation != [Stages]int{}
}

func (j Job) clone() Job {
	j.Launches = slices.Clone(j.Launches)
	if j.Incident != nil {
		incident := *j.Incident
		j.Incident = &incident
	}
	return j
}

// ErrNotFound is returned for unknown job IDs.
var ErrNotFound = errors.New("job not found")

// Tx is one transition: the job as it will be stored and the events recorded
// with it.
type Tx struct {
	Job
	events []events.Event
	seq    int
	now    int64
}

// Record adds an event. An empty attemptID marks an event outside any attempt.
func (t *Tx) Record(attemptID, typ string, details map[string]any) {
	var owner *string
	if attemptID != "" {
		owner = &attemptID
	}
	t.seq++
	t.events = append(t.events, events.Event{Seq: t.seq, JobID: t.ID, AttemptID: owner, Type: typ,
		TimeUnixMs: t.now, Details: details})
}

// record is one journal line.
type record struct {
	Job    Job            `json:"job"`
	Events []events.Event `json:"events,omitempty"`
}

type entry struct {
	path   string
	size   int64 // bytes of complete, flushed lines
	job    Job
	events []events.Event
}

// apply takes over a journal line. Memory is only ever filled from lines, so it
// always holds what a restart would read.
func (e *entry) apply(line []byte) error {
	var r record
	if err := json.Unmarshal(line, &r); err != nil {
		return err
	}
	e.job = r.Job
	e.events = append(e.events, r.Events...)
	return nil
}

// Store is the job table.
type Store struct {
	dir   string
	write sync.Mutex // serializes transitions, held while a line is flushed

	mu   sync.RWMutex // guards the fields below and the entries, never held during I/O
	jobs []*entry     // in submission order
	byID map[string]*entry
}

// Open replays the journals in dir, which is created when absent.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	paths, err := filepath.Glob(filepath.Join(dir, "*"+journalSuffix))
	if err != nil {
		return nil, err
	}
	s := &Store{dir: dir, byID: map[string]*entry{}}
	for _, path := range paths {
		e, err := load(path)
		if err != nil {
			return nil, fmt.Errorf("journal %s: %w", path, err)
		}
		if e != nil {
			s.jobs = append(s.jobs, e)
			s.byID[e.job.ID] = e
		}
	}
	sort.Slice(s.jobs, func(a, b int) bool { return s.jobs[a].job.Order < s.jobs[b].job.Order })
	return s, nil
}

// load replays one journal. A crash can cut off the last line, whose transition
// then never took effect. A journal without a line belongs to a submission that
// was never answered.
func load(path string) (*entry, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	e := &entry{path: path, size: int64(bytes.LastIndexByte(data, '\n') + 1)}
	if e.size == 0 {
		return nil, os.Remove(path)
	}
	if err := os.Truncate(path, e.size); err != nil {
		return nil, err
	}
	for _, line := range bytes.Split(data[:e.size-1], []byte{'\n'}) {
		if err := e.apply(line); err != nil {
			return nil, err
		}
	}
	return e, nil
}

func newID() (string, error) {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "j-" + hex.EncodeToString(b[:]), nil
}

// createJournal makes an empty journal whose directory entry survives a crash.
func createJournal(path string) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// appendLine returns once the line is durable, or leaves the journal as it was.
func appendLine(path string, size int64, line []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	if _, err = file.WriteAt(line, size); err == nil {
		err = file.Sync()
	}
	if err != nil {
		_ = file.Truncate(size)
	}
	return err
}

// transition stores one change of an entry. The caller holds s.write.
func (s *Store) transition(e *entry, fn func(*Tx)) (Job, error) {
	tx := &Tx{Job: e.job.clone(), seq: len(e.events), now: time.Now().UnixMilli()}
	fn(tx)
	tx.UpdatedUnixMs = tx.now
	line, err := json.Marshal(record{Job: tx.Job, Events: tx.events})
	if err != nil {
		return Job{}, err
	}
	line = append(line, '\n')
	if err := appendLine(e.path, e.size, line); err != nil {
		return Job{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e.size += int64(len(line))
	if err := e.apply(line); err != nil {
		return Job{}, err
	}
	return e.job.clone(), nil
}

// Create stores a new PENDING job together with its job_submitted event.
func (s *Store) Create(sp spec.JobSpec) (Job, error) {
	s.write.Lock()
	defer s.write.Unlock()
	id, err := newID()
	if err != nil {
		return Job{}, err
	}
	e := &entry{path: filepath.Join(s.dir, id+journalSuffix),
		job: Job{ID: id, Order: len(s.jobs), Spec: sp, State: Pending, CreatedUnixMs: time.Now().UnixMilli()}}
	if err := createJournal(e.path); err != nil {
		return Job{}, err
	}
	job, err := s.transition(e, func(tx *Tx) {
		tx.Record("", "job_submitted", map[string]any{"name": sp.Name})
	})
	if err != nil {
		return Job{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs = append(s.jobs, e)
	s.byID[id] = e
	return job, nil
}

// Change applies fn to a copy of the job and stores the result together with
// the events that fn records. After an error the job is what it was before.
func (s *Store) Change(id string, fn func(*Tx)) (Job, error) {
	s.write.Lock()
	defer s.write.Unlock()
	e, ok := s.byID[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	return s.transition(e, fn)
}

// Get returns a copy of the job.
func (s *Store) Get(id string) (Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.byID[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	return e.job.clone(), nil
}

// List returns copies of all jobs in submission order.
func (s *Store) List() []Job {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Job, 0, len(s.jobs))
	for _, e := range s.jobs {
		out = append(out, e.job.clone())
	}
	return out
}

// Events returns the history of a job. Entries never change once they are
// stored, so the caller reads them without a copy.
func (s *Store) Events(id string) []events.Event {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.byID[id]
	if !ok {
		return nil
	}
	return e.events[:len(e.events):len(e.events)]
}
