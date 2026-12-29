// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package raftlog

// Closing the log, and the bytes it holds that are not written (REQ-F1-OPS-001: a server told to stop exits within 5
// s). The writer waits for a segment when the one it writes in is used up and there is no next one: the volume
// refuses it, or is late with it. Entries are queued behind it that it can not write, and Close, which waited for the
// queue to be written, waited for ever.

import (
	"testing"
	"time"
)

// closeWithin calls l.Close and fails the test if it does not return within d. It returns how long it took.
func closeWithin(t *testing.T, l *Log, d time.Duration) time.Duration {
	t.Helper()
	done := make(chan struct{})
	start := time.Now()
	go func() { l.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("Close did not return within %v: it waits for a writer that waits for a segment", d)
	}
	return time.Since(start)
}

// TestCloseDoesNotWaitForAWriterThatHasNoSegment: the volume refuses the next segment, and the entries queued do not
// fit in what is left of the current one (a follower can have taken them while its segment was late). The writer
// waits for a segment it is not given; Close returns at once, the writer stops, and nothing past the segment was
// reported durable.
func TestCloseDoesNotWaitForAWriterThatHasNoSegment(t *testing.T) {
	vol := newVolume(0)
	useVolume(t, vol)
	tryEvery(t, 10*time.Millisecond)
	l, st := openBatch(t, t.TempDir(), vol, Hooks{})
	appendMiB(l, 1, below+4) // the last two do not fit in the segment, and there is no other
	waitFor(t, "the writer to wait at the end of the segment", 5*time.Second, func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		return l.stalled
	})
	if d := closeWithin(t, l, 5*time.Second); d > closeWait {
		t.Fatalf("Close took %v, a writer that has nothing it can write must not be waited for", d)
	}
	select {
	case <-l.done:
	case <-time.After(2 * time.Second):
		t.Fatal("the writer is still running after Close")
	}
	if got := st.get(); got > below+2 {
		t.Fatalf("durable through %d, which includes entries that were never written", got)
	}
}

// TestCloseDoesNotWaitForALateSegment: the same with a segment that is only late (the preallocation is under way
// and does not end). The writer is inside it and can not notice the Close before it ends, so Close waits for the
// writer for a while (closeWait/2) and returns; the writer stops when the preallocation ends.
func TestCloseDoesNotWaitForALateSegment(t *testing.T) {
	vol := newVolume(100)
	vol.holdBack()
	useVolume(t, vol)
	tryEvery(t, 10*time.Millisecond)
	l, _ := openBatch(t, t.TempDir(), vol, Hooks{})
	appendMiB(l, 1, below+4)
	waitFor(t, "the writer to wait at the end of the segment", 5*time.Second, func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		return l.stalled
	})
	if d := closeWithin(t, l, 5*time.Second); d > closeWait {
		t.Fatalf("Close took %v with the next segment late", d)
	}
	vol.release()
	select {
	case <-l.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the writer is still running after Close and the segment")
	}
}

// TestCloseWritesWhatIsQueued: a writer that can write is waited for, and what it wrote is durable and recovered.
func TestCloseWritesWhatIsQueued(t *testing.T) {
	dir := t.TempDir()
	l, st := openBatch(t, dir, nil, Hooks{})
	appendMiB(l, 1, 20)
	l.Close()
	if got := st.get(); got != 20 {
		t.Fatalf("durable through %d after Close, want 20", got)
	}
	l2, _ := openBatch(t, dir, nil, Hooks{})
	if l2.Last() != 20 {
		t.Fatalf("recovered through %d, want 20", l2.Last())
	}
}

// TestQueuedCountsTheDataNotWrittenYet: Queued is the data handed to Append that the writer has not written. It stays
// while the writer waits for a segment, and falls to zero when the segment comes and the writer has written it all.
func TestQueuedCountsTheDataNotWrittenYet(t *testing.T) {
	vol := newVolume(0)
	useVolume(t, vol)
	tryEvery(t, 10*time.Millisecond)
	l, st := openBatch(t, t.TempDir(), vol, Hooks{})
	if q := l.Queued(); q != 0 {
		t.Fatalf("an empty log: Queued %d", q)
	}
	appendMiB(l, 1, below+6) // 31 entries fit in the segment; the last 4 wait for a segment the volume refuses
	waitFor(t, "the writer to wait at the end of the segment", 5*time.Second, func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		return l.stalled
	})
	want := int64(below+6-31) << 20
	if q := l.Queued(); q != want {
		t.Fatalf("Queued %d with 4 MiB of entries waiting for a segment, want %d", q, want)
	}
	appendMiB(l, below+7, below+7)
	if q := l.Queued(); q != want+1<<20 {
		t.Fatalf("Queued %d after one more entry of 1 MiB, want %d", q, want+1<<20)
	}
	vol.setSegments(1)
	waitFor(t, "every entry to be durable", 10*time.Second, func() bool { return st.get() == below+7 })
	if q := l.Queued(); q != 0 {
		t.Fatalf("Queued %d with every entry written", q)
	}
}
