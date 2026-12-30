// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"sync"
	"time"
)

const (
	// A revocation, a policy change or a republish takes effect here when the lease on the old state ends.
	leaseTTL = 750 * time.Millisecond
	// From this age a lease in use is renewed in the background, so that requests rarely wait for an answer.
	renewAfter = 250 * time.Millisecond
)

// leases holds answers of the control service for a short time. Only an answer renews a lease, never an error, and
// its age counts from the moment the question was sent.
type leases[V any] struct {
	fetch func(id string) (V, error)
	now   func() time.Time

	mu      sync.Mutex
	recent  map[string]lease[V]
	older   map[string]lease[V] // granted before the last turnover, which drops them once all have ended
	turned  time.Time
	pending map[string]*question[V]
}

type lease[V any] struct {
	value V
	since time.Time
}

// question is a call to the control service that every request for the same object waits for.
type question[V any] struct {
	answered chan struct{}
	value    V
	err      error
}

func newLeases[V any](fetch func(id string) (V, error)) *leases[V] {
	return &leases[V]{
		fetch:   fetch,
		now:     time.Now,
		recent:  make(map[string]lease[V]),
		pending: make(map[string]*question[V]),
	}
}

func (l *leases[V]) get(id string) (V, error) {
	l.mu.Lock()
	now := l.now()
	held, ok := l.recent[id]
	if !ok {
		held, ok = l.older[id]
	}
	age := now.Sub(held.since)
	if ok && age < renewAfter {
		l.mu.Unlock()
		return held.value, nil
	}
	asked := l.pending[id]
	if asked == nil {
		asked = &question[V]{answered: make(chan struct{})}
		l.pending[id] = asked
		go l.ask(id, asked, now)
	}
	l.mu.Unlock()
	if ok && age < leaseTTL {
		return held.value, nil
	}
	<-asked.answered
	return asked.value, asked.err
}

func (l *leases[V]) ask(id string, asked *question[V], since time.Time) {
	asked.value, asked.err = l.fetch(id)
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.pending, id)
	if asked.err == nil {
		if now := l.now(); now.Sub(l.turned) >= leaseTTL {
			l.older, l.recent, l.turned = l.recent, make(map[string]lease[V]), now
		}
		l.recent[id] = lease[V]{value: asked.value, since: since}
	}
	close(asked.answered)
}

// size counts the objects held, including those whose lease has ended since the last turnover.
func (l *leases[V]) size() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := len(l.recent)
	for id := range l.older {
		if _, ok := l.recent[id]; !ok {
			n++
		}
	}
	return n
}
