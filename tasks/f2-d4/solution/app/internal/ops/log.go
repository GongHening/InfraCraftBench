// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package ops holds the operations side of the server: the JSON logger, the metrics of interfaces/observability.md and the admin
// endpoints of interfaces/admin.yaml (health, readiness, the KV view, the KV flush and /metrics).
package ops

import (
	"io"
	"log/slog"
)

// tsLayout is RFC 3339 in UTC with millisecond precision.
const tsLayout = "2006-01-02T15:04:05.000Z"

// NewLogger returns the logger of a process: one JSON object per line on w with the fields of interfaces/observability.md Section 4: ts
// (RFC 3339, UTC, millisecond precision), level (debug, info, warn or error), service, node and msg. Further key/value pairs of a
// call become further members.
func NewLogger(w io.Writer, service, node string, level slog.Level) *slog.Logger {
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level, ReplaceAttr: replaceAttr})
	return slog.New(h).With("service", service, "node", node)
}

// replaceAttr renames and reformats the three members that slog writes by itself.
func replaceAttr(groups []string, a slog.Attr) slog.Attr {
	if len(groups) > 0 {
		return a
	}
	switch a.Key {
	case slog.TimeKey:
		return slog.String("ts", a.Value.Time().UTC().Format(tsLayout))
	case slog.LevelKey:
		if l, ok := a.Value.Any().(slog.Level); ok {
			return slog.String("level", levelName(l))
		}
	}
	return a
}

// levelName maps a slog level to one of the four names of the card.
func levelName(l slog.Level) string {
	switch {
	case l >= slog.LevelError:
		return "error"
	case l >= slog.LevelWarn:
		return "warn"
	case l >= slog.LevelInfo:
		return "info"
	default:
		return "debug"
	}
}
