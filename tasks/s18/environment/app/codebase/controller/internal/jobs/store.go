// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package jobs

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// ErrNotFound is returned for unknown job IDs.
var ErrNotFound = errors.New("job not found")

// Store keeps jobs in memory and persists them under the controller state directory.
type Store struct {
	mu     sync.Mutex
	dir    string
	jobs   map[string]*Job
	order  []string
	events map[string][]Event
	seq    int64
}

// NowMs is the controller wall clock in Unix milliseconds.
func NowMs() int64 { return time.Now().UnixMilli() }

// NewID returns a random identifier with the given prefix.
func NewID(prefix string, bytes int) string {
	raw := make([]byte, bytes)
	if _, err := rand.Read(raw); err != nil {
		panic(err)
	}
	return prefix + hex.EncodeToString(raw)
}

// Open loads persisted jobs and events.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{dir: dir, jobs: map[string]*Job{}, events: map[string][]Event{}}
	raw, err := os.ReadFile(filepath.Join(dir, "jobs.json"))
	switch {
	case err == nil:
		var saved []*Job
		if err := json.Unmarshal(raw, &saved); err != nil {
			return nil, fmt.Errorf("jobs.json: %w", err)
		}
		for _, job := range saved {
			s.jobs[job.ID] = job
			s.order = append(s.order, job.ID)
		}
	case errors.Is(err, os.ErrNotExist):
	default:
		return nil, err
	}
	matches, err := filepath.Glob(filepath.Join(dir, "events-*.jsonl"))
	if err != nil {
		return nil, err
	}
	for _, path := range matches {
		id := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(path), "events-"), ".jsonl")
		if err := s.loadEvents(id, path); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *Store) loadEvents(id, path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		var event Event
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			continue // torn tail after a crash
		}
		s.events[id] = append(s.events[id], event)
		if event.Seq > s.seq {
			s.seq = event.Seq
		}
	}
	return scanner.Err()
}

func (s *Store) persistLocked() error {
	list := make([]*Job, 0, len(s.order))
	for _, id := range s.order {
		list = append(list, s.jobs[id])
	}
	raw, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return err
	}
	tmp := filepath.Join(s.dir, "jobs.json.tmp")
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(s.dir, "jobs.json"))
}

// Create registers a new queued job.
func (s *Store) Create(spec Spec) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job := &Job{ID: NewID("j-", 6), Spec: spec, State: Queued, LastStep: -1, CreatedMs: NowMs()}
	s.jobs[job.ID] = job
	s.order = append(s.order, job.ID)
	if err := s.persistLocked(); err != nil {
		return Job{}, err
	}
	return job.clone(), nil
}

// Get returns a copy of the job.
func (s *Store) Get(id string) (Job, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[id]
	if !ok {
		return Job{}, false
	}
	return job.clone(), true
}

// List returns copies of all jobs in submission order.
func (s *Store) List() []Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Job, 0, len(s.order))
	for _, id := range s.order {
		out = append(out, s.jobs[id].clone())
	}
	return out
}

// Update mutates a job under the store lock and persists it.
func (s *Store) Update(id string, mutate func(*Job)) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	mutate(job)
	if err := s.persistLocked(); err != nil {
		return Job{}, err
	}
	return job.clone(), nil
}

// AddEvent appends an event to the job's log.
func (s *Store) AddEvent(id, kind, attempt string, detail map[string]interface{}) Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	if detail == nil {
		detail = map[string]interface{}{}
	}
	event := Event{Seq: s.seq, Type: kind, AtMs: NowMs(), AttemptID: attempt, Detail: detail}
	s.events[id] = append(s.events[id], event)
	if raw, err := json.Marshal(event); err == nil {
		path := filepath.Join(s.dir, "events-"+id+".jsonl")
		if file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644); err == nil {
			file.Write(append(raw, '\n'))
			file.Close()
		}
	}
	return event
}

// Events returns events with Seq greater than after, ordered by Seq.
func (s *Store) Events(id string, after int64) []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Event
	for _, event := range s.events[id] {
		if event.Seq > after {
			out = append(out, event)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out
}
