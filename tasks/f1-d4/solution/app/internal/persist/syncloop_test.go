// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package persist

import (
	"fmt"
	"testing"
	"time"

	"kvref/internal/engine"
)

// TestSyncLoopWhileTheWriterRotates: with sync=batch the log syncs the segment it is in every syncEvery, while the
// writer moves on to the next segment and closes the one it leaves. The sync holds the descriptor it uses, and a
// segment that was closed under it is not an error (the writer synced it when it left). Without that the race
// detector reports the use of a descriptor that another goroutine closes, and a sync of a descriptor that was closed
// (or given to another file) fails, which the log answers by exiting (exit code 4). Run with -race.
func TestSyncLoopWhileTheWriterRotates(t *testing.T) {
	old := syncEvery
	syncEvery = time.Millisecond
	t.Cleanup(func() { syncEvery = old })
	dir := t.TempDir()
	eng := engine.New(1 << 30)
	st, err := Open(dir, false, eng, Hooks{Fatal: failOnFatal})
	if err != nil {
		t.Fatal(err)
	}
	eng.SetLog(st.Append)
	start := time.Now()
	var last uint64
	for i := 0; time.Since(start) < 500*time.Millisecond; i++ {
		_, lsn, err := submit(eng, testOp{key: fmt.Sprintf("k%d", i%6), n: 100}, byte(i))
		if err != nil {
			t.Fatal(err)
		}
		last = lsn
	}
	if n := segmentCount(st.WAL); n < 10 {
		t.Fatalf("%d segments: the writer did not rotate enough to be a test", n)
	}
	st.WAL.WaitDurable(last)
	closeStore(st)
}
