// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ops

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

var tsRE = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$`)

func lines(t *testing.T, b *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, l := range strings.Split(strings.TrimSuffix(b.String(), "\n"), "\n") {
		if l == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("log line %q is not a JSON object: %v", l, err)
		}
		out = append(out, m)
	}
	return out
}

// Every line has exactly the fields of observability.md Section 4: ts (RFC 3339, UTC, milliseconds), level, service, node, msg.
func TestLoggerFields(t *testing.T) {
	var b bytes.Buffer
	log := newLogger(&b, "f2ref", "n1", slog.LevelDebug)
	before := time.Now().Add(-time.Second)
	log.Debug("d")
	log.Info("started", "listen", "127.0.1.1:8000", "blocks", 1344)
	log.Warn("w")
	log.Error("e", "error", "boom")
	after := time.Now().Add(time.Second)
	got := lines(t, &b)
	if len(got) != 4 {
		t.Fatalf("%d lines, want 4:\n%s", len(got), b.String())
	}
	for i, want := range []struct{ level, msg string }{{"debug", "d"}, {"info", "started"}, {"warn", "w"}, {"error", "e"}} {
		m := got[i]
		ts, _ := m["ts"].(string)
		if !tsRE.MatchString(ts) {
			t.Errorf("line %d: ts %q is not RFC 3339 UTC with milliseconds", i, ts)
		}
		if tm, err := time.Parse(time.RFC3339Nano, ts); err != nil || tm.Before(before) || tm.After(after) {
			t.Errorf("line %d: ts %q (%v) is not about now (%v)", i, ts, err, time.Now())
		}
		if m["level"] != want.level || m["msg"] != want.msg || m["service"] != "f2ref" || m["node"] != "n1" {
			t.Errorf("line %d: %v, want level %s, msg %s, service f2ref, node n1", i, m, want.level, want.msg)
		}
		for _, k := range []string{"time", "source"} {
			if _, ok := m[k]; ok {
				t.Errorf("line %d has the member %q", i, k)
			}
		}
	}
	if got[1]["listen"] != "127.0.1.1:8000" || got[1]["blocks"] != float64(1344) || got[3]["error"] != "boom" {
		t.Errorf("extra members lost: %v %v", got[1], got[3])
	}
}

func TestLoggerLevelFilter(t *testing.T) {
	var b bytes.Buffer
	log := newLogger(&b, "f2ref", "", slog.LevelWarn)
	log.Debug("no")
	log.Info("no")
	log.Warn("yes")
	got := lines(t, &b)
	if len(got) != 1 || got[0]["msg"] != "yes" || got[0]["node"] != "" {
		t.Errorf("lines %v, want only the warning (and an empty node)", got)
	}
}

// A line is written by one Write, so concurrent loggers never interleave.
func TestLoggerLinesDoNotInterleave(t *testing.T) {
	var b bytes.Buffer
	log := newLogger(&lockedWriter{w: &b}, "f2ref", "n1", slog.LevelInfo)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				log.Info("line", "i", i, "pad", strings.Repeat("x", 300))
			}
		}()
	}
	wg.Wait()
	if got := lines(t, &b); len(got) != 8*200 {
		t.Errorf("%d parsable lines, want %d", len(got), 8*200)
	}
}

// lockedWriter makes bytes.Buffer safe for the test; the handler of slog serializes its Write calls itself.
type lockedWriter struct {
	mu sync.Mutex
	w  *bytes.Buffer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

func TestLevelName(t *testing.T) {
	for l, want := range map[slog.Level]string{
		slog.LevelDebug - 4: "debug", slog.LevelDebug: "debug", slog.LevelInfo: "info", slog.LevelInfo + 1: "info",
		slog.LevelWarn: "warn", slog.LevelWarn + 2: "warn", slog.LevelError: "error", slog.LevelError + 4: "error",
	} {
		if got := levelName(l); got != want {
			t.Errorf("levelName(%v) = %q, want %q", l, got, want)
		}
	}
}

func TestParseLevel(t *testing.T) {
	for in, want := range map[string]slog.Level{
		"debug": slog.LevelDebug, "INFO": slog.LevelInfo, " warn ": slog.LevelWarn, "Warning": slog.LevelWarn, "error": slog.LevelError,
	} {
		if got, err := ParseLevel(in); err != nil || got != want {
			t.Errorf("ParseLevel(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"", "trace", "fatal", "info+2"} {
		if _, err := ParseLevel(in); err == nil {
			t.Errorf("ParseLevel(%q) did not fail", in)
		}
	}
}
