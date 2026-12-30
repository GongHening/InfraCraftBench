// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package events

import "testing"

func TestPagingCoversHistory(t *testing.T) {
	history := make([]Event, 7)
	for i := range history {
		history[i] = Event{Seq: i + 1, JobID: "j-1", Type: "checkpoint_committed"}
	}
	for _, limit := range []int{1, 3, 7, 500} {
		seen := 0
		for after := 0; after != -1; {
			page, next := Page(history, after, limit)
			for _, event := range page {
				seen++
				if event.Seq != seen {
					t.Fatalf("limit %d: got seq %d, want %d", limit, event.Seq, seen)
				}
			}
			after = next
		}
		if seen != len(history) {
			t.Fatalf("limit %d: paging returned %d events, want %d", limit, seen, len(history))
		}
	}
}

func TestPageAfterTheEnd(t *testing.T) {
	page, next := Page(nil, 0, 10)
	if page == nil || len(page) != 0 || next != -1 {
		t.Fatalf("unexpected page %v next %d", page, next)
	}
}
