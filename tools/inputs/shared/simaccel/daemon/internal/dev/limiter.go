package dev

import (
	"sync"

	"infracraftbench/simaccel/daemon/internal/timing"
)

// limiter is a token bucket for the calls other than Step (DESIGN.md D23: 50,000 per second per device [initial]).
type limiter struct {
	mu     sync.Mutex
	on     bool
	perNs  float64
	burst  float64
	tokens float64
	last   int64
}

func (l *limiter) init(ratePerSec uint32) {
	if ratePerSec == 0 {
		return
	}
	l.on = true
	l.perNs = float64(ratePerSec) / 1e9
	l.burst = float64(ratePerSec) / 10
	if l.burst < 64 {
		l.burst = 64
	}
	l.tokens = l.burst
	l.last = timing.Now()
}

func (l *limiter) allow() bool {
	if !l.on {
		return true
	}
	now := timing.Now()
	l.mu.Lock()
	l.tokens += float64(now-l.last) * l.perNs
	if l.tokens > l.burst {
		l.tokens = l.burst
	}
	l.last = now
	ok := l.tokens >= 1
	if ok {
		l.tokens--
	}
	l.mu.Unlock()
	return ok
}
