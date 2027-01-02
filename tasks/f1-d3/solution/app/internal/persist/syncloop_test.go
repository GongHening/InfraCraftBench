// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package persist

import (
	"fmt"
	"testing"
	"time"

	"kvref/internal/engine"
)

// A writer in batch mode must still make progress across segment boundaries.
func TestBatchWriterRotates(t *testing.T) {
	dir := t.TempDir()
	eng := engine.New(1 << 30)
	st, err := Open(dir, false, eng, Hooks{Fatal: failOnFatal})
	if err != nil {
		t.Fatal(err)
	}
	defer closeStore(st)
	eng.SetLog(st.Append)
	// The payload alone must cross ten segment boundaries, regardless
	// of how many records the writer combines into each batch.
	const valueBytes = 100
	writes := int(10*SegmentBytes/valueBytes) + 1
	done := make(chan error, 1)
	go func() {
		var last uint64
		for i := 0; i < writes; i++ {
			_, lsn, err := submit(eng, testOp{key: fmt.Sprintf("k%d", i%6), n: valueBytes}, byte(i))
			if err != nil {
				done <- err
				return
			}
			last = lsn
		}
		st.WAL.WaitDurable(last)
		done <- nil
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("writer stalled: %d of %d writes durable", st.WAL.DurableLSN(), writes)
	}
	if got := st.WAL.DurableLSN(); got != uint64(writes) {
		t.Fatalf("only %d of %d writes durable after WaitDurable", got, writes)
	}
	if n := segmentCount(st.WAL); n < 10 {
		t.Fatalf("%d segments: the writer did not rotate enough to be a test", n)
	}
}
