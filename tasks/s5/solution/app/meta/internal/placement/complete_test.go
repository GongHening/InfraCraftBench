// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package placement

import (
	"slices"
	"testing"
)

func TestCompleteReplacesOnlyLostNodes(t *testing.T) {
	keep := []string{"a", "f", "l"}
	nodes, err := Complete(cluster()[1:], keep) // without "a"
	if err != nil || !slices.Equal(nodes, []string{"f", "l", "b"}) {
		t.Fatalf("Complete = %v, %v", nodes, err)
	}
	if nodes, err := Complete(cluster()[4:], keep); err != ErrNoCapacity {
		t.Fatalf("two racks were accepted: %v, %v", nodes, err)
	}
}
