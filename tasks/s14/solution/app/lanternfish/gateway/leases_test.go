// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type reply struct {
	value string
	err   error
}

// manualLeases answers each question with the next reply, at a time that the test sets.
func manualLeases() (l *leases[string], replies chan reply, clock *atomic.Int64) {
	replies, clock = make(chan reply), new(atomic.Int64)
	l = newLeases(func(string) (string, error) {
		next := <-replies
		return next.value, next.err
	})
	l.now = func() time.Time { return time.Unix(1000, clock.Load()) }
	return l, replies, clock
}

// answer ends the open question about an object.
func answer(l *leases[string], replies chan reply, id string, next reply) {
	l.mu.Lock()
	open := l.pending[id]
	l.mu.Unlock()
	replies <- next
	<-open.answered
}

func expect(t *testing.T, l *leases[string], id, value string, err error) {
	t.Helper()
	if got, gotErr := l.get(id); got != value || gotErr != err {
		t.Fatalf("got %q, %v; want %q, %v", got, gotErr, value, err)
	}
}

func TestLeaseIsRenewedInTheBackground(t *testing.T) {
	l, replies, clock := manualLeases()
	go func() { replies <- reply{value: "old"} }()
	expect(t, l, "a", "old", nil)
	clock.Store(int64(renewAfter))
	expect(t, l, "a", "old", nil)
	answer(l, replies, "a", reply{value: "new"})
	expect(t, l, "a", "new", nil)
	// The age counts from the question, so the renewed lease ends one lease time after it.
	clock.Store(int64(renewAfter + leaseTTL))
	go func() { replies <- reply{value: "newer"} }()
	expect(t, l, "a", "newer", nil)
}

func TestErrorsNeverExtendALease(t *testing.T) {
	l, replies, clock := manualLeases()
	down := errors.New("down")
	go func() { replies <- reply{value: "old"} }()
	expect(t, l, "a", "old", nil)
	clock.Store(int64(leaseTTL - 1))
	expect(t, l, "a", "old", nil)
	answer(l, replies, "a", reply{err: down})
	clock.Store(int64(leaseTTL))
	go func() { replies <- reply{err: down} }()
	expect(t, l, "a", "", down)
}

func TestEndedLeasesAreDropped(t *testing.T) {
	l, replies, clock := manualLeases()
	for i, id := range []string{"a", "b", "c"} {
		clock.Store(int64(i) * int64(leaseTTL))
		go func() { replies <- reply{value: id} }()
		expect(t, l, id, id, nil)
	}
	if l.size() != 2 {
		t.Fatalf("%d leases are held", l.size())
	}
}
