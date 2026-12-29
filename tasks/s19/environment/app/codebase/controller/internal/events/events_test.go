// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package events

import "testing"

func TestPagingCoversHistory(t *testing.T) {
	log := NewLog()
	for i := 0; i < 7; i++ {
		log.Append("j-1", "", "stage_started", map[string]any{"stage": i % 4})
	}
	seen := 0
	offset := 0
	for offset != -1 {
		page, next := log.Page("j-1", offset, 3)
		seen += len(page)
		offset = next
	}
	if seen != 7 {
		t.Fatalf("paging returned %d events, want 7", seen)
	}
}

func TestEmptyJob(t *testing.T) {
	page, next := NewLog().Page("missing", 0, 10)
	if len(page) != 0 || next != -1 {
		t.Fatalf("unexpected page %v next %d", page, next)
	}
}
