// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package events keeps the per-job event history shown by the API.
package events

import (
	"sync"
	"time"
)

// Event is one entry in a job's history.
type Event struct {
	Seq        int            `json:"seq"`
	JobID      string         `json:"job_id"`
	AttemptID  string         `json:"attempt_id,omitempty"`
	Type       string         `json:"type"`
	TimeUnixMs int64          `json:"time_unix_ms"`
	Details    map[string]any `json:"details"`
}

// Log is an in-memory, append-only event history per job.
type Log struct {
	mu    sync.Mutex
	byJob map[string][]Event
}

// NewLog returns an empty log.
func NewLog() *Log {
	return &Log{byJob: map[string][]Event{}}
}

// Append records an event and returns it.
func (l *Log) Append(jobID, attemptID, typ string, details map[string]any) Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	if details == nil {
		details = map[string]any{}
	}
	ev := Event{Seq: len(l.byJob[jobID]), JobID: jobID, AttemptID: attemptID, Type: typ,
		TimeUnixMs: time.Now().UnixMilli(), Details: details}
	l.byJob[jobID] = append(l.byJob[jobID], ev)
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
