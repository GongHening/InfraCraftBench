// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package wal

import (
	"strings"
	"testing"
)

func TestBatchFitsInOneReply(t *testing.T) {
	log, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	body := strings.Repeat("x", 3<<20)
	for i := 0; i < 4; i++ {
		if _, err := log.Append(1, body); err != nil {
			t.Fatal(err)
		}
	}
	if batch := log.From(0, 0); len(batch) != 2 || batch[1].LSN != 2 {
		t.Fatalf("a batch of 3 MiB records holds %d of them, want 2", len(batch))
	}
	if batch := log.From(3, 0); len(batch) != 1 || batch[0].LSN != 4 {
		t.Fatalf("the last batch holds %d records", len(batch))
	}
	if batch := log.From(4, 0); len(batch) != 0 {
		t.Fatalf("%d records after the last one", len(batch))
	}
}
