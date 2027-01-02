// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package persist

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"kvref/internal/engine"
)

func TestBatchAcknowledgmentWaitsForSync(t *testing.T) {
	synced, release := make(chan struct{}), make(chan struct{})
	eng := engine.New(1024)
	st, err := Open(t.TempDir(), false, eng, Hooks{Fatal: failOnFatal, ObserveFsync: func(time.Duration) {
		select {
		case <-synced:
		default:
			close(synced)
			<-release
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer closeStore(st)
	eng.SetLog(st.Append)
	_, lsn := mustSubmit(t, eng, testOp{key: "k", n: 20}, 1)
	select {
	case <-synced:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("the batch writer did not sync")
	}
	early := st.WAL.DurableLSN()
	close(release)
	st.WAL.WaitDurable(lsn)
	if early >= lsn {
		t.Fatal("batch was released before its sync completed")
	}
}

func TestRecoveryReclaimsOldDeletesAndExpiriesBeforeServing(t *testing.T) {
	dir := t.TempDir()
	now := int64(time.Second)
	open := func() (*Store, *engine.Engine) {
		eng := engine.New(100)
		eng.SetClock(func() int64 { return now })
		st, err := Open(dir, true, eng, Hooks{Fatal: failOnFatal})
		if err != nil {
			t.Fatal(err)
		}
		eng.SetLog(st.Append)
		return st, eng
	}
	st, eng := open()
	mustSubmit(t, eng, testOp{key: "A", n: 10}, 1)
	mustSubmit(t, eng, testOp{key: "A", del: true}, 2)
	mustSubmit(t, eng, testOp{key: "C", ttl: 1000, n: 10}, 3)
	now += int64(engine.TombstoneRetention + 2*time.Second)
	eng.Advance()
	if _, used, _ := eng.Stats(); used != 0 {
		t.Fatalf("old tombstones still use %d bytes", used)
	}
	mustSubmit(t, eng, testOp{key: "Y", n: 1}, 4)
	mustSubmit(t, eng, testOp{key: "Y", del: true}, 5)
	_, lsn := mustSubmit(t, eng, testOp{key: "B", n: 98}, 6)
	st.WAL.WaitDurable(lsn)
	closeStore(st)

	st, eng = open()
	defer closeStore(st)
	if live, used, capacity := eng.Stats(); live != 1 || used != capacity {
		t.Errorf("at readiness: live=%d, used=%d, capacity=%d", live, used, capacity)
	}
	if v, result, _ := eng.Put([]byte("B"), make([]byte, 98), false, 0, 0); result != engine.OK || v != 2 {
		t.Fatalf("equal-size overwrite returned %v version %d", result, v)
	}
	v, lsn := mustSubmit(t, eng, testOp{key: "Y"}, 7)
	st.WAL.WaitDurable(lsn)
	if v != 3 {
		t.Fatalf("lost a young tombstone, version %d", v)
	}
}

func TestShrinkWithoutLogGrowth(t *testing.T) {
	dir := t.TempDir()
	snapshot := make(chan struct{}, 2)
	eng := engine.New(1 << 30)
	st, err := Open(dir, true, eng, Hooks{Fatal: failOnFatal, SnapshotDone: func() { snapshot <- struct{}{} }})
	if err != nil {
		t.Fatal(err)
	}
	defer closeStore(st)
	eng.SetLog(st.Append)
	mustSubmit(t, eng, testOp{key: "a", n: 10}, 1)
	idx, err := st.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	<-snapshot
	// A sparse stand-in for the old snapshot keeps this test small. Its size
	// is the upper bound on allocation that the compactor must account for.
	if err := os.Truncate(filepath.Join(dir, snapName(idx)), 512<<20); err != nil {
		t.Fatal(err)
	}
	_, lsn := mustSubmit(t, eng, testOp{key: "a", del: true}, 2)
	st.WAL.WaitDurable(lsn)
	select {
	case <-snapshot:
		if st.SnapshotIndex() != lsn {
			t.Fatal("the new snapshot did not cover the delete")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the large snapshot was kept after a small delete")
	}
}
