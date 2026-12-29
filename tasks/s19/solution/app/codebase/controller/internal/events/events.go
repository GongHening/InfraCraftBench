// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package events keeps the per-job event history shown by the API.
package events

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Event is one entry in a job's history.
type Event struct {
	Seq        int            `json:"seq"`
	JobID      string         `json:"job_id"`
	AttemptID  *string        `json:"attempt_id"`
	Type       string         `json:"type"`
	TimeUnixMs int64          `json:"time_unix_ms"`
	Details    map[string]any `json:"details"`
}

// Log is an in-memory, append-only event history per job.
type Log struct {
	mu    sync.Mutex
	byJob map[string][]Event
	dir   string
}

// NewLog returns an empty log.
func NewLog() *Log {
	return &Log{byJob: map[string][]Event{}}
}

// OpenLog recovers complete event pages from atomic per-job snapshots.
func OpenLog(dir string) (*Log, error) {
	l := NewLog()
	l.dir = dir
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	paths, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, err
	}
	for _, path := range paths {
		var rows []Event
		body, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		if err = json.Unmarshal(body, &rows); err != nil {
			return nil, err
		}
		if len(rows) > 0 {
			l.byJob[rows[0].JobID] = rows
		}
	}
	return l, nil
}

func (l *Log) save(job string, rows []Event) error {
	if l.dir == "" {
		return nil
	}
	data, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	path := filepath.Join(l.dir, job+".json")
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	ce := f.Close()
	if err != nil {
		return err
	}
	if ce != nil {
		return ce
	}
	if err = os.Rename(tmp, path); err != nil {
		return err
	}
	dir, err := os.Open(l.dir)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// Append records an event and returns it.
func (l *Log) Append(jobID, attemptID, typ string, details map[string]any) Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	if details == nil {
		details = map[string]any{}
	}
	var owner *string
	if attemptID != "" {
		owner = &attemptID
	}
	ev := Event{Seq: 1 + len(l.byJob[jobID]), JobID: jobID, AttemptID: owner, Type: typ,
		TimeUnixMs: time.Now().UnixMilli(), Details: details}
	rows := append(l.byJob[jobID], ev)
	if err := l.save(jobID, rows); err != nil {
		panic(err)
	}
	l.byJob[jobID] = rows
	return ev
}

// Page returns up to limit events starting at offset and the next offset, or
// -1 when the page reaches the end of the history.
func (l *Log) Page(jobID string, offset, limit int) ([]Event, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	all := l.byJob[jobID]
	if offset < 0 {
		offset = 0
	}
	if offset >= len(all) {
		return []Event{}, -1
	}
	end := offset + limit
	if end >= len(all) {
		return append([]Event(nil), all[offset:]...), -1
	}
	return append([]Event(nil), all[offset:end]...), end
}

// Count returns the number of events of a job.
func (l *Log) Count(jobID string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.byJob[jobID])
}
