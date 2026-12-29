// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package raftlog

// The log's reserve (REQ-F1-RES-001, REQ-F1-DUR-003). The log keeps the next segment preallocated ahead of time and
// takes entries into the reserved space only, so that what it admitted can be made durable even on a full volume.
// While the next segment is only being preallocated (the disk is slow, or contended by the other nodes) the log is
// not full: the volume has room. These tests hold it to that:
//
//   - the log is Full only when the volume refused the next segment (and less than fullMargin is left), never
//     while the segment is just late;
//   - the log asks for the next segment as soon as it is a quarter into the current one, and on opening when it
//     recovers that far into a segment, without waiting for the periodic try;
//   - nothing admitted is lost when the segment is late or refused: it is durable once the volume gives one.
//
// The volume is simulated by replacing fallocate (SetFallocate): it takes a number of segments and then fails with
// ENOSPC, and a test can hold a preallocation back. Segments are the real ones (SegmentBytes, 32 MiB), written in
// entries of 1 MiB; nothing is synced (sync=batch), so that this takes a second.

import (
	"bytes"
	"sync"
	"syscall"
	"testing"
	"time"

	"kvref/internal/raft"
)

// volume stands in for the data volume: it has room for `segments` more preallocated segments, then refuses with
// ENOSPC. holdBack makes the preallocations that start from then on wait for release.
type volume struct {
	mu       sync.Mutex
	segments int
	hold     chan struct{}
	started  chan struct{} // a value for each preallocation that starts (the sender does not wait)
	signals  int           // the next calls fail with EINTR, as a filesystem that sees a signal while it allocates
}

func newVolume(segments int) *volume {
	return &volume{segments: segments, started: make(chan struct{}, 1024)}
}

func (v *volume) fallocate(fd int, mode uint32, off, length int64) error {
	v.mu.Lock()
	hold := v.hold
	v.mu.Unlock()
	select {
	case v.started <- struct{}{}:
	default:
	}
	if hold != nil {
		<-hold
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.signals > 0 {
		v.signals--
		return syscall.EINTR
	}
	if v.segments == 0 {
		return syscall.ENOSPC
	}
	v.segments--
	return fallocateAgain(fd, mode, off, length)
}

func (v *volume) holdBack() {
	v.mu.Lock()
	if v.hold == nil {
		v.hold = make(chan struct{})
	}
	v.mu.Unlock()
}

func (v *volume) release() {
	v.mu.Lock()
	if v.hold != nil {
		close(v.hold)
		v.hold = nil
	}
	v.mu.Unlock()
}

func (v *volume) setSegments(n int) { v.mu.Lock(); v.segments = n; v.mu.Unlock() }

func (v *volume) left() int { v.mu.Lock(); defer v.mu.Unlock(); return v.segments }

// useVolume makes v the volume of the logs the test opens.
func useVolume(t testing.TB, v *volume) {
	t.Helper()
	restore := SetFallocate(v.fallocate)
	t.Cleanup(func() {
		v.release() // a preallocation held back would keep preallocMu for ever
		restore()
	})
}

// tryEvery makes the logs opened from now on try again to preallocate every d instead of every 200 ms.
func tryEvery(t testing.TB, d time.Duration) {
	t.Helper()
	old := retryEvery
	retryEvery = d
	t.Cleanup(func() { retryEvery = old })
}

// stable follows the Stable hook.
type stable struct {
	mu    sync.Mutex
	index uint64
}

func (s *stable) get() uint64 { s.mu.Lock(); defer s.mu.Unlock(); return s.index }

// openBatch opens a log (sync=batch) in dir on the volume vol (nil: the real one), closed when the test ends. Close
// waits for what is queued, so a volume that holds back or refuses is given room first.
func openBatch(t testing.TB, dir string, vol *volume, hooks Hooks) (*Log, *stable) {
	t.Helper()
	st := &stable{}
	hooks.Stable = func(i, _ uint64) { st.mu.Lock(); st.index = i; st.mu.Unlock() }
	hooks.Fatal = func(ev string, err error) { panic(ev + ": " + err.Error()) }
	l, err := Open(dir, false, hooks)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if vol != nil {
			vol.release()
			vol.setSegments(1000)
		}
		l.Close()
	})
	return l, st
}

var mib = bytes.Repeat([]byte{'m'}, 1<<20)

// appendMiB queues entries first..last, each of 1 MiB.
func appendMiB(l *Log, first, last uint64) {
	for i := first; i <= last; i++ {
		l.Append([]raft.Entry{{Index: i, Term: 1, Data: mib}}, 0)
	}
}

func waitFor(t testing.TB, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(timeout); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("%s: not after %v", what, timeout)
		}
	}
}

func used(l *Log) int64 { l.mu.Lock(); defer l.mu.Unlock(); return l.curOff }

// below is the number of entries of 1 MiB after which less than fullMargin is left in the first segment.
const below = 29

// TestPendingSegmentDoesNotMakeTheLogFull: the log is used up to within fullMargin of its segment and the next
// segment is being preallocated, slowly. The volume has room: the log is not full. What was queued beyond the
// segment waits for the next one and is durable when it comes.
func TestPendingSegmentDoesNotMakeTheLogFull(t *testing.T) {
	vol := newVolume(100)
	vol.holdBack()
	useVolume(t, vol)
	tryEvery(t, 10*time.Millisecond)
	l, st := openBatch(t, t.TempDir(), vol, Hooks{})
	appendMiB(l, 1, below)
	l.Sync()
	select {
	case <-vol.started:
	case <-time.After(5 * time.Second):
		t.Fatal("the next segment was not asked for with the log 29 MiB into its segment")
	}
	if left := SegmentBytes - used(l); left >= fullMargin {
		t.Fatalf("%d bytes are left in the segment, the test needs less than %d", left, fullMargin)
	}
	if l.Full() {
		t.Fatalf("the log is Full with %d MiB of %d used and the next segment only being preallocated (the volume has room)",
			used(l)>>20, SegmentBytes>>20)
	}
	// Four more entries: two fit in the segment, two need the next one, which is late: the writer waits for it
	// (the group is reported durable when it is complete).
	appendMiB(l, below+1, below+4)
	time.Sleep(200 * time.Millisecond)
	if got := st.get(); got != below {
		t.Fatalf("durable through %d while the next segment is missing, want %d", got, below)
	}
	if l.Full() {
		t.Fatal("the log is Full while the next segment is only being preallocated")
	}
	vol.release()
	waitFor(t, "every admitted entry to be durable", 10*time.Second, func() bool { return st.get() == below+4 })
	if l.Full() || l.Last() != below+4 {
		t.Fatalf("Full %v, last %d, want false and %d", l.Full(), l.Last(), below+4)
	}
	if got, err := l.Entries(below+3, below+5, 4<<20); err != nil || len(got) != 2 || len(got[1].Data) != 1<<20 {
		t.Fatalf("reading the entries written after the wait: %d entries, %v", len(got), err)
	}
}

// TestFullWhenTheVolumeRefuses: the volume refuses the next segment. With the segment used up to within fullMargin
// the log is full; everything admitted before is durable; when the volume has room again the log takes entries again,
// without a restart.
func TestFullWhenTheVolumeRefuses(t *testing.T) {
	vol := newVolume(0)
	useVolume(t, vol)
	tryEvery(t, 10*time.Millisecond)
	l, st := openBatch(t, t.TempDir(), vol, Hooks{})
	appendMiB(l, 1, below)
	waitFor(t, "the entries to be durable", 5*time.Second, func() bool { return st.get() == below })
	waitFor(t, "the log to be full", 5*time.Second, l.Full)
	vol.setSegments(2) // space is freed
	waitFor(t, "the log to take entries again", 5*time.Second, func() bool { return !l.Full() })
	appendMiB(l, below+1, below+5) // crosses into the new segment
	waitFor(t, "the entries after the volume had room", 10*time.Second, func() bool { return st.get() == below+5 })
}

// TestSegmentRefusedAfterWaiting: the next segment is late, then the volume refuses it. The log becomes full, and
// what was admitted while it was late is made durable when the volume has room.
func TestSegmentRefusedAfterWaiting(t *testing.T) {
	vol := newVolume(100)
	vol.holdBack()
	useVolume(t, vol)
	tryEvery(t, 10*time.Millisecond)
	l, st := openBatch(t, t.TempDir(), vol, Hooks{})
	appendMiB(l, 1, below+4) // the last two need the next segment
	waitFor(t, "the writer to reach the end of the segment", 5*time.Second, func() bool { return SegmentBytes-used(l) < 1<<20 })
	time.Sleep(200 * time.Millisecond)
	if l.Full() {
		t.Fatal("the log is Full while the next segment is only being preallocated")
	}
	vol.setSegments(0) // the volume has no room after all
	vol.release()
	waitFor(t, "the log to learn that the volume refused the segment", 5*time.Second, l.Full)
	if got := st.get(); got > below+4 {
		t.Fatalf("durable through %d", got)
	}
	vol.setSegments(1)
	waitFor(t, "the entries admitted before the refusal", 10*time.Second, func() bool { return st.get() == below+4 })
	waitFor(t, "the log to take entries again", 5*time.Second, func() bool { return !l.Full() })
}

// TestNextSegmentIsAskedForAtAQuarter: the log asks for the next segment when it passes a quarter of the current
// one, not at the next periodic try (here an hour away).
func TestNextSegmentIsAskedForAtAQuarter(t *testing.T) {
	vol := newVolume(100)
	useVolume(t, vol)
	tryEvery(t, time.Hour)
	l, _ := openBatch(t, t.TempDir(), vol, Hooks{})
	appendMiB(l, 1, 7)
	l.Sync()
	select {
	case <-vol.started:
		t.Fatalf("the next segment was asked for with %d MiB of %d used", used(l)>>20, SegmentBytes>>20)
	case <-time.After(100 * time.Millisecond):
	}
	appendMiB(l, 8, 9)
	l.Sync()
	select {
	case <-vol.started:
	case <-time.After(2 * time.Second):
		t.Fatalf("the next segment was not asked for with %d MiB of %d used", used(l)>>20, SegmentBytes>>20)
	}
}

// TestRecoveredLogAsksForTheNextSegmentAtOnce: a log that recovers more than a quarter into its segment asks for
// the next one when it opens.
func TestRecoveredLogAsksForTheNextSegmentAtOnce(t *testing.T) {
	dir := t.TempDir()
	l, st := openBatch(t, dir, nil, Hooks{})
	appendMiB(l, 1, 9)
	waitFor(t, "the entries to be durable", 5*time.Second, func() bool { return st.get() == 9 })
	l.Close()
	vol := newVolume(100)
	useVolume(t, vol)
	tryEvery(t, time.Hour)
	l, _ = openBatch(t, dir, vol, Hooks{})
	if l.Last() != 9 {
		t.Fatalf("recovered through %d, want 9", l.Last())
	}
	select {
	case <-vol.started:
	case <-time.After(2 * time.Second):
		t.Fatal("the next segment was not asked for on opening a log 9 MiB into its segment")
	}
}

// TestInterruptedPreallocationIsNotAFullVolume: a signal can interrupt the fallocate that reserves a segment (tmpfs checks
// for signals while it allocates): the call fails with EINTR. That is not a volume that refuses the space: the log tries
// again at once and gets its segment; it is never Full (it would answer NO_SPACE with room on the volume until its next
// try, here an hour away).
func TestInterruptedPreallocationIsNotAFullVolume(t *testing.T) {
	vol := newVolume(100)
	vol.signals = 3
	useVolume(t, vol)
	tryEvery(t, time.Hour)
	l, st := openBatch(t, t.TempDir(), vol, Hooks{})
	appendMiB(l, 1, 10) // past a quarter of the segment: the log asks for the next one
	waitFor(t, "the next segment", 5*time.Second, func() bool { l.mu.Lock(); defer l.mu.Unlock(); return l.next != nil })
	l.mu.Lock()
	failed := l.nextFail
	l.mu.Unlock()
	if failed || l.Full() {
		t.Fatalf("the log has its segment and remembers a refusal (%v) or is Full (%v): an interrupted call is not a refusal", failed, l.Full())
	}
	if left := vol.left(); left != 99 {
		t.Fatalf("the volume gave %d segments, want 1", 100-left)
	}
	waitFor(t, "the entries to be durable", 5*time.Second, func() bool { return st.get() == 10 })
}

// fallocateAgain is the real fallocate, again if a signal interrupts it (tmpfs checks for signals while it allocates). The
// simulated volume has counted the segment it gives before it calls it: an interrupted call must not use the segment up.
func fallocateAgain(fd int, mode uint32, off, length int64) error {
	for {
		if err := syscall.Fallocate(fd, mode, off, length); err != syscall.EINTR {
			return err
		}
	}
}
