// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package prefix indexes full, immutable KV blocks on one device. The device does not
// reference-count sequence block tables. A cache entry and each mapping in a live
// sequence therefore hold independent references to the physical block.
package prefix

import (
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"sync"
)

type Key [sha256.Size]byte

func (k Key) MarshalText() ([]byte, error) { return []byte(hex.EncodeToString(k[:])), nil }

func (k *Key) UnmarshalText(text []byte) error {
	if len(text) != 2*len(k) {
		return errors.New("invalid prefix key length")
	}
	_, err := hex.Decode(k[:], text)
	return err
}

// Keys includes the complete history up to each block, its position and its cache
// domain. A partial trailing block is always private to the writing sequence.
func Keys(domain string, tokens []uint32, width int) []Key {
	if width <= 0 {
		return nil
	}
	keys := make([]Key, 0, len(tokens)/width)
	input := make([]byte, sha256.Size+8+4*width)
	parent := sha256.Sum256([]byte(domain))
	for i := 0; len(tokens) >= width; i++ {
		copy(input, parent[:])
		binary.LittleEndian.PutUint64(input[sha256.Size:], uint64(i))
		for j, token := range tokens[:width] {
			binary.LittleEndian.PutUint32(input[sha256.Size+8+4*j:], token)
		}
		parent = sha256.Sum256(input)
		keys = append(keys, parent)
		tokens = tokens[width:]
	}
	return keys
}

type block struct {
	key      Key
	id       uint32
	parent   *block
	children int
	users    int // live mappings, in addition to the cache's own reference
	indexed  bool
	lru      *list.Element
}

type Cache struct {
	mu          sync.Mutex
	byKey       map[Key]*block
	byID        map[uint32]*block
	reclaimable int
	unused      list.List // unpinned leaves, oldest first
}

// Reset discards a whole device epoch. Nothing in that epoch may be freed or reused.
func (c *Cache) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.byKey = make(map[Key]*block)
	c.byID = make(map[uint32]*block)
	c.unused.Init()
	c.reclaimable = 0
}

func (c *Cache) eligible(b *block) {
	if b.indexed && b.children == 0 && b.users == 0 {
		if b.lru == nil {
			b.lru = c.unused.PushBack(b)
		}
	} else if b.lru != nil {
		c.unused.Remove(b.lru)
		b.lru = nil
	}
}

// Match counts consecutive cached blocks. It does not update eviction recency;
// a router may ask every replica but actually schedule the request on just one.
func (c *Cache) Match(keys []Key) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, k := range keys {
		if c.byKey[k] == nil {
			return i
		}
	}
	return len(keys)
}

// Acquire maps the longest available prefix into a new sequence. The caller limits
// the keys so at least one prompt token can be run in a sampling PREFILL entry.
func (c *Cache) Acquire(keys []Key) []uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []uint32
	for _, key := range keys {
		b := c.byKey[key]
		if b == nil {
			break
		}
		if b.users == 0 {
			c.reclaimable--
		}
		b.users++
		c.eligible(b)
		ids = append(ids, b.id)
	}
	return ids
}

// Publish is called only after a successful Step has written a complete prompt
// block. The writing sequence already owns the block. Simultaneous writers can
// compute independent copies; only the first copy becomes canonical.
func (c *Cache) Publish(keys []Key, blocks []uint32, first, end int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := first; i < end; i++ {
		key, id := keys[i], blocks[i]
		if c.byKey[key] != nil || c.byID[id] != nil {
			continue
		}
		var parent *block
		if i > 0 {
			parent = c.byKey[keys[i-1]]
			if parent == nil {
				continue
			}
			parent.children++
			c.eligible(parent)
		}
		b := &block{key: key, id: id, parent: parent, users: 1, indexed: true}
		c.byKey[key], c.byID[id] = b, b
	}
}

// Release returns the physical blocks that have no references. It also handles
// previously flushed cache entries that remained mapped by more than one sequence.
func (c *Cache) Release(ids []uint32) []uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var free []uint32
	for _, id := range ids {
		b := c.byID[id]
		if b == nil {
			free = append(free, id)
			continue
		}
		if b.users <= 0 {
			panic("released an unmapped prefix block")
		}
		b.users--
		if b.users == 0 && b.indexed {
			c.reclaimable++
		}
		if !b.indexed && b.users == 0 {
			delete(c.byID, id)
			free = append(free, id)
		} else {
			c.eligible(b)
		}
	}
	return free
}

func (c *Cache) Evict(n int) []uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []uint32
	for len(ids) < n && c.unused.Len() > 0 {
		b := c.unused.Front().Value.(*block)
		c.unused.Remove(b.lru)
		c.reclaimable--
		delete(c.byKey, b.key)
		delete(c.byID, b.id)
		if b.parent != nil {
			b.parent.children--
			c.eligible(b.parent)
		}
		ids = append(ids, b.id)
	}
	return ids
}

func (c *Cache) Flush() []uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var free []uint32
	for id, b := range c.byID {
		if b.users == 0 {
			free = append(free, id)
			delete(c.byID, id)
		}
		b.indexed, b.parent, b.lru = false, nil, nil
	}
	clear(c.byKey)
	c.unused.Init()
	c.reclaimable = 0
	return free
}

func (c *Cache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.byKey)
}

// Reclaimable counts idle cache blocks that can be used to admit other work.
func (c *Cache) Reclaimable() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reclaimable
}
