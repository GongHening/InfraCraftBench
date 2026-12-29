// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package prefix

import (
	"slices"
	"testing"
)

func TestPrefixOwnershipThroughEvictionFlushAndReset(t *testing.T) {
	var c Cache
	c.Reset()
	tokens := []uint32{0, 1, 2, 3, 4, 5, 6}
	keys := Keys("model", tokens, 2)
	if len(keys) != 3 || keys[1] == Keys("other", tokens, 2)[1] || keys[1] == Keys("model", []uint32{0, 0, 2, 3}, 2)[1] {
		t.Fatal("prefix identity lost its position, scope or history")
	}
	ids := []uint32{7, 9, 11}
	c.Publish(keys, ids, 0, 3)
	if got := c.Acquire(keys[:2]); !slices.Equal(got, ids[:2]) {
		t.Fatal("wrong prefix mapping", got)
	}
	c.Publish(keys, []uint32{17, 19, 21}, 0, 3)
	if got := c.Release([]uint32{17, 19, 21}); !slices.Equal(got, []uint32{17, 19, 21}) {
		t.Fatal("duplicate writers became shared", got)
	}
	if free := c.Release(ids); len(free) != 0 {
		t.Fatal("cached blocks released", free)
	}
	if got := c.Evict(3); !slices.Equal(got, ids[2:]) {
		t.Fatal("eviction ignored active mappings", got)
	}
	if c.Match(keys) != 2 {
		t.Fatal("live parent keys were lost")
	}
	if got := c.Acquire(keys); !slices.Equal(got, ids[:2]) {
		t.Fatal("shared reader lost prefix", got)
	}
	if free := c.Flush(); len(free) != 0 || c.Len() != 0 {
		t.Fatal("flush released active mappings", free)
	}
	if free := c.Release(ids[:2]); len(free) != 0 {
		t.Fatal("first reader released shared block", free)
	}
	if free := c.Release(ids[:2]); !slices.Equal(free, ids[:2]) {
		t.Fatal("last reader leaked block", free)
	}
	c.Publish(keys, ids, 0, 3)
	c.Reset()
	if c.Match(keys) != 0 || len(c.Flush()) != 0 {
		t.Fatal("physical block IDs escaped their epoch")
	}
}
