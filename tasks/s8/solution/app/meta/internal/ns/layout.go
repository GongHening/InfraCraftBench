// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"sort"

	"lattice.local/meta/internal/kv"
	"lattice.local/meta/internal/lmp"
)

func chunkList(chunks []ChunkRef) []lmp.Value {
	out := make([]lmp.Value, 0, len(chunks))
	for _, c := range chunks {
		chain := make([]lmp.Value, 0, len(c.Chain))
		for _, n := range c.Chain {
			chain = append(chain, n)
		}
		out = append(out, []lmp.Value{c.Index, c.ID, uint64(c.Len), uint64(c.CRC), chain})
	}
	return out
}

func parseChunkList(raw []lmp.Value) ([]ChunkRef, error) {
	out := make([]ChunkRef, 0, len(raw))
	for _, item := range raw {
		row, ok := item.([]lmp.Value)
		if !ok || len(row) != 5 {
			return nil, StInval
		}
		a := lmp.Args(row)
		idx, err1 := a.Uint(0)
		id, err2 := a.Str(1)
		n, err3 := a.Uint(2)
		crc, err4 := a.Uint(3)
		chain, err5 := a.List(4)
		if firstErr(err1, err2, err3, err4, err5) != nil || len(id) != 32 || n > 4<<20 {
			return nil, StInval
		}
		ref := ChunkRef{Index: idx, ID: id, Len: uint32(n), CRC: uint32(crc)}
		for _, c := range chain {
			b, ok := c.([]byte)
			if !ok {
				return nil, StInval
			}
			ref.Chain = append(ref.Chain, string(b))
		}
		out = append(out, ref)
	}
	return out, nil
}

// mergeChunks replaces chunks by index and trims chunks past the end of file.
func mergeChunks(old, updates []ChunkRef, size uint64, chunkKiB uint32) []ChunkRef {
	chunkBytes := uint64(chunkKiB) * 1024
	byIndex := make(map[uint64]ChunkRef, len(old)+len(updates))
	for _, c := range old {
		byIndex[c.Index] = c
	}
	for _, c := range updates {
		byIndex[c.Index] = c
	}
	out := make([]ChunkRef, 0, len(byIndex))
	for _, c := range byIndex {
		start := c.Index * chunkBytes
		if start >= size {
			continue
		}
		if start+uint64(c.Len) > size {
			c.Len = uint32(size - start)
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Index < out[j].Index })
	return out
}

// commit replaces chunks of a file through a write handle and sets its size.
func (s *Service) commit(sess string, h, ino, size uint64, chunks []ChunkRef, keep, generation uint64) ([]lmp.Value, error) {
	held, node, err := s.handleInode(sess, h)
	if err != nil {
		return nil, err
	}
	if !held.Write || held.Ino != ino {
		return nil, StStale
	}
	// The same session can hold multiple write handles. A stale draft has
	// no effect. Record its empty reply so even a delayed retry must rebase.
	if node.Gen != generation {
		return []lmp.Value{}, nil
	}
	if err = s.consumeIntents(sess, h, chunks); err != nil {
		return nil, err
	}
	// Discard chunks beyond the lowest pending truncate even if the file
	// grew again before fsync. The client replaces a partially cut chunk.
	base := node.Chunks
	if keep < node.Size {
		base = mergeChunks(base, nil, keep, node.ChunkKiB)
	}
	updated := mergeChunks(base, chunks, size, node.ChunkKiB)
	if err = s.retireChunks(append(node.Chunks, chunks...), updated); err != nil {
		return nil, err
	}
	node.Chunks = updated
	node.Size = size
	node.MtimeNs = nowNs()
	node.Gen++
	if err = s.write(shardOf(ino), put(inodeKey(ino), node)); err != nil {
		return nil, err
	}
	return AttrList(node), nil
}

// allocChunks chooses new chunk IDs and the chunk servers for them. Every ID is recorded as an intent of the handle,
// so a chunk that never becomes part of a layout is reclaimed with the handle.
func (s *Service) allocChunks(sess string, h uint64, indexes []uint64) ([]lmp.Value, error) {
	held, _, err := s.handleInode(sess, h)
	if err != nil {
		return nil, err
	}
	if !held.Write {
		return nil, StStale
	}
	width := min(len(s.healthy), s.inv.Params.Replication)
	if width < 2 {
		return nil, StIO
	}
	prefix := intentPrefix(handleKey(sess, h))
	intents := make([]kv.Mutation, 0, len(indexes))
	placements := make([]lmp.Value, 0, len(indexes))
	for _, index := range indexes {
		ref := ChunkRef{ID: randomID(16), Index: index}
		first := int(fnv32(ref.ID) % uint32(len(s.healthy)))
		members := make([]lmp.Value, 0, width)
		for k := 0; k < width; k++ {
			server := s.healthy[(first+k)%len(s.healthy)]
			ref.Chain = append(ref.Chain, server.ID)
			members = append(members, []lmp.Value{server.ID, server.Addr()})
		}
		intents = append(intents, put(prefix+ref.ID, ref))
		placements = append(placements, []lmp.Value{ref.ID, members})
	}
	if err = s.write(hashShard(sess), intents...); err != nil {
		return nil, err
	}
	return placements, nil
}

// retireChunks gives up the references of old that live does not keep. The chunks that have no owner left go into one
// tombstone, and the collector deletes their replicas. An ID in a tombstone is never used again, so the collector may
// do that at any later time and more than once.
func (s *Service) retireChunks(old, live []ChunkRef) error {
	kept := make(map[string]bool, len(live))
	for _, ref := range live {
		kept[ref.ID] = true
	}
	var unowned []ChunkRef
	for _, ref := range old {
		if kept[ref.ID] {
			continue
		}
		last, err := s.changeOwners(ref, false)
		if err != nil {
			return err
		}
		if last {
			unowned = append(unowned, ref)
		}
	}
	if len(unowned) == 0 {
		return nil
	}
	id := unowned[0].ID
	return s.write(hashShard(id), put(tombstoneKey(id), Tombstone{Chunks: unowned}))
}
