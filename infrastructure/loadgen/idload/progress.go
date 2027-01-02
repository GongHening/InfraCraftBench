package main

import (
	"encoding/json"
	"os"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// Optional live observations for callers that stop the generator before
// the end of a run. These count this client's traffic alone, excluding
// preload, HELLO and any separate probes.
type progressCounts struct {
	Scheduled int64 `json:"scheduled"`
	Sent      int64 `json:"sent"`
	Answered  int64 `json:"answered"`
	OK        int64 `json:"ok"`
	Failed    int64 `json:"failed"`
}

type progressPoint struct {
	At  int64 `json:"at_ns"`
	GET progressCounts
	PUT progressCounts
}

type progressLog struct {
	mu sync.Mutex
	progressPoint
	stop chan struct{}
	done chan error
}

func (l *progressLog) counts(op string) *progressCounts {
	if op == "GET" {
		return &l.GET
	}
	return &l.PUT
}

func (l *progressLog) schedule(op string) {
	l.mu.Lock()
	l.counts(op).Scheduled++
	l.mu.Unlock()
}

func (l *progressLog) flushed(batch []*pending) {
	l.mu.Lock()
	for _, p := range batch {
		if !p.counted {
			l.counts(p.req.Op).Sent++
			p.counted = true
		}
	}
	l.mu.Unlock()
}

func (l *progressLog) complete(p *pending, status string) {
	l.mu.Lock()
	c := l.counts(p.req.Op)
	if status != "" {
		// A reply can arrive before the writer records the flush.
		if !p.counted {
			c.Sent++
			p.counted = true
		}
		c.Answered++
	}
	if status == "OK" {
		c.OK++
	} else {
		c.Failed++
	}
	l.mu.Unlock()
}

func (l *progressLog) snapshot(enc *json.Encoder) error {
	var ts unix.Timespec
	l.mu.Lock()
	err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts)
	point := l.progressPoint
	l.mu.Unlock()
	if err != nil {
		return err
	}
	point.At = ts.Nano()
	return enc.Encode(point)
}

func startProgress(path string) (*progressLog, error) {
	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	l := &progressLog{stop: make(chan struct{}), done: make(chan error, 1)}
	enc := json.NewEncoder(file)
	if err := l.snapshot(enc); err != nil {
		file.Close()
		return nil, err
	}
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		var err error
		for stopping := false; err == nil && !stopping; {
			select {
			case <-ticker.C:
			case <-l.stop:
				stopping = true
			}
			err = l.snapshot(enc)
		}
		if closeErr := file.Close(); err == nil {
			err = closeErr
		}
		l.done <- err
	}()
	return l, nil
}

func (l *progressLog) finish() error {
	close(l.stop)
	return <-l.done
}
