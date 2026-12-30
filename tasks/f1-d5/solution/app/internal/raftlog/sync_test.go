// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package raftlog

import (
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"kvref/internal/raft"
)

// Run the real writer without the periodic batch flush or preallocation.
// These entries fit in the first segment.
func newSyncLog(t *testing.T, always bool, hooks Hooks) *Log {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "log-")
	if err != nil {
		t.Fatal(err)
	}
	s := &segment{f: f, path: f.Name()}
	l := &Log{sync: always, cur: s, segs: []*segment{s}, hooks: hooks, done: make(chan struct{})}
	l.cond = sync.NewCond(&l.mu)
	go l.run()
	t.Cleanup(func() {
		l.Close()
		f.Close()
	})
	return l
}

// The writer is paused in a hook. Wait until Sync has accepted its group
// before queuing the next operation.
func enqueueSync(t *testing.T, l *Log, groups int) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- l.Sync() }()
	for end := time.Now().Add(2 * time.Second); ; time.Sleep(time.Millisecond) {
		l.mu.Lock()
		n := len(l.syncs)
		l.mu.Unlock()
		if n == groups {
			return done
		}
		if time.Now().After(end) {
			t.Fatalf("waiting for %d sync groups, got %d", groups, n)
		}
	}
}

func syncResult(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("Sync did not return")
		return nil
	}
}

func TestSyncStopsAtItsOwnGroup(t *testing.T) {
	for _, always := range []bool{true, false} {
		name := "batch"
		if always {
			name = "always"
		}
		t.Run(name, func(t *testing.T) {
			at := make(chan uint64, 2)
			resume := make(chan struct{})
			defer close(resume)
			var flushed atomic.Int32
			l := newSyncLog(t, always, Hooks{
				ObserveFsync: func(time.Duration) { flushed.Add(1) },
				Stable: func(i, _ uint64) {
					if i == 1 || i == 7 {
						at <- i
						<-resume
					}
				},
			})
			wait := func(index uint64) {
				select {
				case i := <-at:
					if i != index {
						t.Fatalf("writer reached %d, want %d", i, index)
					}
				case <-time.After(2 * time.Second):
					t.Fatalf("writer did not reach %d", index)
				}
			}
			l.Append([]raft.Entry{{Index: 1, Term: 1}}, 1)
			wait(1)
			l.Reset(5, 2)
			l.Append([]raft.Entry{{Index: 6, Term: 2}}, 6)
			first := enqueueSync(t, l, 1)
			l.Append([]raft.Entry{{Index: 7, Term: 2}}, 7)
			second := enqueueSync(t, l, 2)
			resume <- struct{}{}
			wait(7)
			if err := syncResult(t, first); err != nil {
				t.Fatal(err)
			}
			if i, term, known := l.Base(); i != 5 || term != 2 || !known || flushed.Load() == 0 {
				t.Fatal("Sync missed the reset marker or returned before flush")
			}
			select {
			case <-second:
				t.Fatal("second Sync passed its unfinished group")
			default:
			}
			resume <- struct{}{}
			if err := syncResult(t, second); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSyncCloseReleasesPendingCalls(t *testing.T) {
	entered, resume := make(chan struct{}), make(chan struct{})
	defer close(resume)
	l := newSyncLog(t, false, Hooks{Stable: func(_, _ uint64) {
		close(entered)
		<-resume
	}})
	l.Append([]raft.Entry{{Index: 1, Term: 1}}, 1)
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("writer did not start")
	}
	pending := enqueueSync(t, l, 1)
	closed := make(chan struct{})
	go func() {
		l.Close()
		close(closed)
	}()
	if err := syncResult(t, pending); !errors.Is(err, errClosed) {
		t.Fatalf("interrupted Sync returned %v", err)
	}
	if err := l.Sync(); !errors.Is(err, errClosed) {
		t.Fatalf("Sync after Close returned %v", err)
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close waited for a blocked writer")
	}
}

func TestSyncFlushesAnEarlierBatchAndReportsFailure(t *testing.T) {
	written := make(chan struct{})
	failed := make(chan error, 1)
	l := newSyncLog(t, false, Hooks{
		Stable: func(_, _ uint64) { close(written) },
		Fatal:  func(_ string, err error) { failed <- err },
	})
	l.Append([]raft.Entry{{Index: 1, Term: 1}}, 1)
	select {
	case <-written:
	case <-time.After(2 * time.Second):
		t.Fatal("writer did not finish the batch")
	}
	// The queue is empty, but this batch still needs its durability call.
	if err := l.cur.f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := l.Sync(); !errors.Is(err, syscall.EBADF) {
		t.Fatalf("Sync hid a flush failure: %v", err)
	}
	select {
	case err := <-failed:
		if !errors.Is(err, syscall.EBADF) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("missing fatal notification")
	}
}
