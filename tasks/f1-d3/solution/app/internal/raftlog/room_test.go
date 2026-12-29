// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package raftlog

import (
	"sync/atomic"
	"testing"
	"time"
)

// TestRoomAndTheHook: Room tells a log that waits for its next segment (RoomWait) from one whose volume refused it
// (RoomFull) and from one that has room (RoomOK), and RoomChanged is called when a preallocation changes that: once
// when the late segment arrives, once when the volume refuses a segment the log waits for, and once when a try
// after a refusal succeeds.
func TestRoomAndTheHook(t *testing.T) {
	t.Run("late segment", func(t *testing.T) {
		vol := newVolume(100)
		vol.holdBack()
		useVolume(t, vol)
		tryEvery(t, 10*time.Millisecond)
		var changes atomic.Int32
		l, _ := openBatch(t, t.TempDir(), vol, Hooks{RoomChanged: func() { changes.Add(1) }})
		if r := l.Room(); r != RoomOK {
			t.Fatalf("an empty log: Room %d, want RoomOK", r)
		}
		appendMiB(l, 1, below)
		l.Sync()
		if r := l.Room(); r != RoomWait {
			t.Fatalf("%d MiB into the segment, the next one late: Room %d, want RoomWait", used(l)>>20, r)
		}
		time.Sleep(50 * time.Millisecond)
		if n := changes.Load(); n != 0 {
			t.Fatalf("RoomChanged called %d times while the segment is late", n)
		}
		vol.release()
		waitFor(t, "RoomOK", 5*time.Second, func() bool { return l.Room() == RoomOK })
		waitFor(t, "RoomChanged", 5*time.Second, func() bool { return changes.Load() == 1 })
		time.Sleep(50 * time.Millisecond)
		if n := changes.Load(); n != 1 {
			t.Fatalf("RoomChanged called %d times for a segment that arrived, want 1", n)
		}
	})
	t.Run("refused after waiting, then given", func(t *testing.T) {
		vol := newVolume(0)
		vol.holdBack()
		useVolume(t, vol)
		tryEvery(t, 10*time.Millisecond)
		var changes atomic.Int32
		l, _ := openBatch(t, t.TempDir(), vol, Hooks{RoomChanged: func() { changes.Add(1) }})
		appendMiB(l, 1, below)
		l.Sync()
		if r := l.Room(); r != RoomWait {
			t.Fatalf("Room %d while the refusal is not known yet, want RoomWait", r)
		}
		vol.release()
		waitFor(t, "RoomFull", 5*time.Second, func() bool { return l.Room() == RoomFull })
		if !l.Full() {
			t.Fatal("Room is RoomFull and Full is false")
		}
		time.Sleep(100 * time.Millisecond) // the tries that fail again change nothing
		if n := changes.Load(); n != 1 {
			t.Fatalf("RoomChanged called %d times for a refusal that was repeated, want 1", n)
		}
		vol.setSegments(1)
		waitFor(t, "RoomOK", 5*time.Second, func() bool { return l.Room() == RoomOK })
		waitFor(t, "RoomChanged", 5*time.Second, func() bool { return changes.Load() == 2 })
		l.mu.Lock()
		forgotten := !l.nextFail
		l.mu.Unlock()
		if !forgotten {
			t.Fatal("the volume's refusal is remembered after it gave a segment: the log would be Full, not waiting, the next time it is short of room")
		}
	})
}

// TestRecoveredNearlyFullLogWaitsAtOnce: a log that recovers with less than fullMargin left in its segment and no
// next segment yet reports RoomWait from the start (the next segment is on its way), not RoomOK.
func TestRecoveredNearlyFullLogWaitsAtOnce(t *testing.T) {
	dir := t.TempDir()
	l, st := openBatch(t, dir, nil, Hooks{})
	appendMiB(l, 1, below)
	waitFor(t, "the entries to be durable", 5*time.Second, func() bool { return st.get() == below })
	l.Close()
	vol := newVolume(100)
	vol.holdBack()
	useVolume(t, vol)
	tryEvery(t, time.Hour)
	l, _ = openBatch(t, dir, vol, Hooks{})
	if r := l.Room(); r != RoomWait {
		t.Fatalf("a log recovered %d MiB into its segment, the next one on its way: Room %d, want RoomWait", used(l)>>20, r)
	}
}
