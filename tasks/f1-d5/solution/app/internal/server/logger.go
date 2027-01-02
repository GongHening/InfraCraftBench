// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package server

import (
	"encoding/json"
	"os"
	"sync"
	"time"

	"kvref/support/wallclock"
)

// Logger writes JSON lines (interfaces/observability.md Section 4).
type Logger struct {
	mu      sync.Mutex
	service string
	node    string
}

func NewLogger(service, node string) *Logger { return &Logger{service: service, node: node} }

func (l *Logger) log(level, msg string, kv ...any) {
	rec := map[string]any{
		"ts":      time.Unix(0, wallclock.UnixNano()).UTC().Format("2006-01-02T15:04:05.000Z07:00"),
		"level":   level,
		"service": l.service,
		"node":    l.node,
		"msg":     msg,
	}
	for i := 0; i+1 < len(kv); i += 2 {
		if k, ok := kv[i].(string); ok {
			rec[k] = kv[i+1]
		}
	}
	b, _ := json.Marshal(rec)
	l.mu.Lock()
	os.Stdout.Write(append(b, '\n'))
	l.mu.Unlock()
}

func (l *Logger) Info(msg string, kv ...any)  { l.log("info", msg, kv...) }
func (l *Logger) Warn(msg string, kv ...any)  { l.log("warn", msg, kv...) }
func (l *Logger) Error(msg string, kv ...any) { l.log("error", msg, kv...) }

// Event logs a named event (field "event"), as requirements that name events demand.
func (l *Logger) Event(level, event, msg string, kv ...any) {
	l.log(level, msg, append([]any{"event", event}, kv...)...)
}
