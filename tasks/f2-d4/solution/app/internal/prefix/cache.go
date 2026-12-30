// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package prefix is the prefix cache of one device: the KV blocks of prompt beginnings that later requests can map into their own
// block tables instead of writing them again. The device knows no owners and counts no references, so the cache does both.
//
// A block belongs to the cache from Publish until Evict, Flush or the last Release after a flush returns its id. Jobs only use it. They
// take the blocks of a prompt in order and give all of them back at once, so whoever uses a block also uses every block before it:
// a block without users is never needed by the ones that are in use, and the cache can give up all of these, the longest beginnings
// first.
package prefix

import (
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// Key names the content of a full block: its tokens, all tokens before them, and what they are the input of.
type Key [sha256.Size]byte

func (k Key) MarshalText() ([]byte, error) { return []byte(hex.EncodeToString(k[:])), nil }

func (k *Key) UnmarshalText(text []byte) error {
	if len(text) != 2*len(k) {
		return errors.New("prefix: a key has 64 hexadecimal digits")
	}
	_, err := hex.Decode(k[:], text)
	return err
}

// Keys returns the keys of the full blocks of a prompt that a request can take from the cache. The block with the last prompt token is
// never one of them: the request has to write that token itself to get its first token from the device. model separates the prompts of
// different models.
func Keys(model string, prompt []uint32, width int) []Key {
	n := (len(prompt) - 1) / width
	if n <= 0 {
		return nil
	}
	keys := make([]Key, n)
	parent := sha256.Sum256([]byte(model))
	input := make([]byte, sha256.Size+4*width)
	for i := range keys {
		copy(input, parent[:])
		for j, token := range prompt[i*width : (i+1)*width] {
			binary.LittleEndian.PutUint32(input[sha256.Size+4*j:], token)
		}
		parent = sha256.Sum256(input)
		keys[i] = parent
	}
	return keys
}

// Claims counts the jobs assigned to a replica or admitted to a batch
// that can share each prompt block, including blocks still to be written.
// The caller serializes access.
type Claims map[Key]int

// Overlap counts the leading blocks already claimed by at least one job.
// The keys include every preceding token, so a miss ends the shared part.
func (c Claims) Overlap(keys []Key) int {
	return sort.Search(len(keys), func(i int) bool { return c[keys[i]] == 0 })
}

func (c Claims) Add(keys []Key) {
	for _, k := range keys {
		c[k]++
	}
}

func (c Claims) Remove(keys []Key) {
	for _, k := range keys {
		if c[k]--; c[k] == 0 {
			delete(c, k)
		}
	}
}

// Block is a device block that belongs to the cache.
type Block struct {
	ID uint32

	key      Key
	parent   *Block // the block before it in the prompt, nil for the first one
	children int    // the cached blocks that continue it
	users    int    // the jobs that have it in their table
	cached   bool   // later requests can find it; false after a flush, while its last users are still there
	released uint64 // when a job gave it back last
	place    *list.Element
}

// Cache is the prefix cache of one device. The engine changes it; Match and Len may be called by any goroutine.
type Cache struct {
	mu     sync.Mutex
	index  map[Key]*Block
	owned  int       // the blocks that belong to the cache, those included that a flush has taken out of the index
	unused int       // the blocks in the index that no job uses
	leaves list.List // those of them that no other block continues, the one that was released first at the front
	clock  uint64    // counts the calls of Release
}

func New() *Cache { return &Cache{index: make(map[Key]*Block)} }

// Match returns the number of leading blocks of a prompt that are cached. It changes nothing: a router asks every replica and sends the
// request to one of them.
func (c *Cache) Match(keys []Key) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, k := range keys {
		if c.index[k] == nil {
			return i
		}
	}
	return len(keys)
}

// Len is the number of blocks that later requests can find.
func (c *Cache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.index)
}

// Owned is the number of device blocks that belong to the cache.
func (c *Cache) Owned() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.owned
}

// Unused is the number of blocks that Evict can return.
func (c *Cache) Unused() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.unused
}

// Take makes the caller a user of the cached block with this key; nil when there is none. The caller already uses the blocks before it.
func (c *Cache) Take(key Key) *Block {
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.index[key]
	if b == nil {
		return nil
	}
	if b.users == 0 {
		c.unused--
	}
	b.users++
	c.sort(b)
	return b
}

// Publish hands a block that the caller has written over to the cache, with the caller as its first user. parent is the block before it,
// which the caller uses. It returns nil, and the block stays with the caller, when nobody could find the block behind its parent any
// more, or when the cache has a block with the same content.
func (c *Cache) Publish(parent *Block, key Key, id uint32) *Block {
	c.mu.Lock()
	defer c.mu.Unlock()
	if parent != nil && !parent.cached || c.index[key] != nil {
		return nil
	}
	b := &Block{ID: id, key: key, parent: parent, users: 1, cached: true}
	if parent != nil {
		parent.children++
	}
	c.index[key] = b
	c.owned++
	return b
}

// Release ends the use of the blocks that one job has taken or published. It returns the ids of those that do not belong to the cache
// any more: a flush has taken them out of the index, and this was their last user.
func (c *Cache) Release(blocks []*Block) (free []uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.clock++
	for _, b := range blocks {
		b.users--
		switch {
		case b.users > 0:
		case b.cached:
			c.unused++
			b.released = c.clock
			c.sort(b)
		default:
			c.owned--
			free = append(free, b.ID)
		}
	}
	return free
}

// Evict takes up to n unused blocks out of the cache and returns their ids: those that were released first, and none before the blocks
// that continue it.
func (c *Cache) Evict(n int) (free []uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for len(free) < n && c.leaves.Len() > 0 {
		b := c.leaves.Remove(c.leaves.Front()).(*Block)
		delete(c.index, b.key)
		c.unused--
		c.owned--
		if b.parent != nil {
			b.parent.children--
			c.sort(b.parent)
		}
		free = append(free, b.ID)
	}
	return free
}

// Flush empties the index: no later request finds a block that is in the cache now. It returns the ids of the unused blocks; the others
// come back with their last Release.
func (c *Cache) Flush() (free []uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, b := range c.index {
		if b.users == 0 {
			free = append(free, b.ID)
		}
		b.cached, b.place = false, nil
	}
	c.owned -= len(free)
	c.unused = 0
	c.leaves.Init()
	clear(c.index)
	return free
}

// Reset forgets every block: the device has lost them all.
func (c *Cache) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.index)
	c.leaves.Init()
	c.owned, c.unused = 0, 0
}

// sort puts the block among the leaves if it is unused and nothing continues it, and takes it out otherwise. A block that becomes a leaf
// because its last child was evicted has been released at the same time or later, so its place is near the front.
func (c *Cache) sort(b *Block) {
	leaf := b.cached && b.users == 0 && b.children == 0
	switch {
	case leaf && b.place == nil:
		if last := c.leaves.Back(); last == nil || last.Value.(*Block).released <= b.released {
			b.place = c.leaves.PushBack(b)
			return
		}
		next := c.leaves.Front()
		for next.Value.(*Block).released <= b.released {
			next = next.Next()
		}
		b.place = c.leaves.InsertBefore(b, next)
	case !leaf && b.place != nil:
		c.leaves.Remove(b.place)
		b.place = nil
	}
}

// Check compares the bookkeeping of the cache with the number of jobs that have each block in their table (for the tests).
func (c *Cache) Check(users map[*Block]int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	flushed, unused, leaves := 0, 0, 0
	for b, n := range users {
		if b.users != n {
			return fmt.Errorf("prefix: block %d has %d users, %d jobs have it in their table", b.ID, b.users, n)
		}
		if !b.cached {
			flushed++
		}
	}
	children := make(map[*Block]int)
	for key, b := range c.index {
		if b.key != key || !b.cached || b.users != users[b] {
			return fmt.Errorf("prefix: block %d has %d users, %d jobs have it in their table", b.ID, b.users, users[b])
		}
		if b.parent != nil {
			children[b.parent]++
			if !b.parent.cached || b.parent.users < b.users {
				return fmt.Errorf("prefix: block %d has %d users, the one before it %d", b.ID, b.users, b.parent.users)
			}
		}
	}
	for _, b := range c.index {
		if b.children != children[b] {
			return fmt.Errorf("prefix: block %d counts %d blocks behind it, there are %d", b.ID, b.children, children[b])
		}
		if b.users == 0 {
			unused++
		}
		leaf := b.users == 0 && b.children == 0
		if leaf {
			leaves++
		}
		if leaf != (b.place != nil) {
			return fmt.Errorf("prefix: block %d: leaf %t, in the list %t", b.ID, leaf, b.place != nil)
		}
	}
	if c.owned != len(c.index)+flushed || c.unused != unused || c.leaves.Len() != leaves {
		return fmt.Errorf("prefix: %d blocks owned, %d unused, %d leaves; counted %d, %d, %d",
			c.owned, c.unused, c.leaves.Len(), len(c.index)+flushed, unused, leaves)
	}
	return nil
}
