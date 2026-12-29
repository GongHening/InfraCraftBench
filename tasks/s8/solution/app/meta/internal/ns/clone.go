// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"encoding/json"
	"errors"

	"lattice.local/meta/internal/kv"
	"lattice.local/meta/internal/lmp"
)

// A sealed ID starts with one owner. Record just the excess, so old layouts,
// unshared writes and fresh upload intents need no new KV traffic. Shared is
// sticky on an existing reference, even if only one owner remains. The count
// belongs to the layout, never to a name, handle or publication token.
func (s *Service) changeOwners(ref ChunkRef, acquire bool) (last bool, err error) {
	if !ref.Shared && !acquire {
		return true, nil
	}
	shard := int(fnv32(ref.ID) % NumShards)
	key := "shares/" + ref.ID
	row, err := s.kv.Get(shard, key)
	var extra uint64
	if err == nil {
		if json.Unmarshal(row.Value, &extra) != nil || extra == 0 {
			return false, StIO
		}
	} else if !errors.Is(err, kv.ErrNotFound) {
		return false, err
	}
	if acquire {
		if extra == ^uint64(0) {
			return false, StNoSpace
		}
		extra++
	} else if extra == 0 {
		return true, nil
	} else {
		extra--
	}
	change := del(key)
	if extra != 0 {
		change = put(key, extra)
	}
	_, err = s.kv.Txn(shard, nil, []kv.Mutation{change})
	return false, err
}

// This callback runs inside the same recoverable KV decision as the request
// receipt. Path resolution, writer exclusion and all ownership changes are
// re-evaluated together on a conflict. Only freshly allocated IDs can enter
// a layout via commit; copying a live layout here is the sole exception.
func (s *Service) clone(src, dst []string) ([]lmp.Value, error) {
	source, err := s.resolve(src)
	if err != nil {
		return nil, err
	}
	if source.IsDir() {
		return nil, StIsDir
	}
	parent, name, err := s.parent(dst)
	if err != nil {
		return nil, err
	}
	if _, _, err = s.getDentry(parent, name); err == nil {
		return nil, StExists
	} else if !errors.Is(err, StNoEnt) {
		return nil, err
	}
	home := shardOf(source.Ino)
	if _, err = s.kv.Get(home, leaseKey(source.Ino)); err == nil {
		return nil, StBusy
	} else if !errors.Is(err, kv.ErrNotFound) {
		return nil, err
	}
	shard := shardOf(parent)
	ino, err := s.allocIno(shard)
	if err != nil {
		return nil, err
	}
	changed := false
	for i, ref := range source.Chunks {
		if _, err = s.changeOwners(ref, true); err != nil {
			return nil, err
		}
		if !ref.Shared {
			source.Chunks[i].Shared = true
			changed = true
		}
	}
	if changed {
		if _, err = s.kv.Txn(home, nil, []kv.Mutation{put(inodeKey(source.Ino), source)}); err != nil {
			return nil, err
		}
	}
	now := nowNs()
	node := Inode{Ino: ino, Type: "f", Mode: source.Mode, Nlink: 1, Size: source.Size,
		MtimeNs: now, CtimeNs: now, ChunkKiB: source.ChunkKiB, Chunks: source.Chunks, Gen: 1}
	_, err = s.kv.Txn(shard, nil, []kv.Mutation{
		put(inodeKey(ino), node), put(dentryKey(parent, name), Dentry{Ino: ino, Type: "f"}),
	})
	return []lmp.Value{ino}, err
}
