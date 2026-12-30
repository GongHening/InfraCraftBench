// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package events defines the entries of a job's history and how the API pages
// through them. The store package keeps the history itself.
package events

// Event is one entry in a job's history.
type Event struct {
	Seq        int            `json:"seq"`
	JobID      string         `json:"job_id"`
	AttemptID  *string        `json:"attempt_id"`
	Type       string         `json:"type"`
	TimeUnixMs int64          `json:"time_unix_ms"`
	Details    map[string]any `json:"details"`
}

// Int returns a whole-number detail. The history is decoded from JSON, which
// turns every number into a float64.
func (e Event) Int(name string) int {
	value, _ := e.Details[name].(float64)
	return int(value)
}

// Page returns up to limit events that follow sequence number after, and the
// sequence number to continue from, or -1 at the end of the history.
func Page(history []Event, after, limit int) ([]Event, int) {
	if after >= len(history) {
		return []Event{}, -1
	}
	end := after + limit
	if end >= len(history) {
		return history[after:], -1
	}
	return history[after:end], end
}
