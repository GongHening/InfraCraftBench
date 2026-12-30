// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"errors"

	"lattice.local/meta/internal/lmp"
)

// changeOwners adds or removes one owner of a chunk and reports whether the last one is gone. The owners of a chunk are
// the files whose layout contains it, never their names or handles. Only the owners after the first are counted, so a
// chunk that was never cloned needs no counter. Its reference is not marked as Shared; the mark stays when a single
// owner is left.
func (s *Service) changeOwners(ref ChunkRef, acquire bool) (last bool, err error) {
	if !ref.Shared && !acquire {
		return true, nil
	}
	shard, key := hashShard(ref.ID), sharesKey(ref.ID)
	var extra uint64
	if err = s.load(shard, key, &extra); err != nil && !errors.Is(err, StNoEnt) {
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
	if extra == 0 {
		return false, s.write(shard, del(key))
	}
	return false, s.write(shard, put(key, extra))
}

// clone creates a file that shares the chunks of a source without a writer. The check of the write lease, the copied
// layout, the owner counts and the new name belong to one transaction. The clone therefore shows one committed version,
// and none of its chunks can be reclaimed in between.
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
	if err = s.vacant(parent, name); err != nil {
		return nil, err
	}
	leased, err := s.leased(source.Ino)
	if err != nil {
		return nil, err
	}
	if leased {
		return nil, StBusy
	}
	ino, err := s.allocIno(shardOf(parent))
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
		if err = s.write(shardOf(source.Ino), put(inodeKey(source.Ino), source)); err != nil {
			return nil, err
		}
	}
	now := nowNs()
	node := Inode{Ino: ino, Type: "f", Mode: source.Mode, Nlink: 1, Size: source.Size,
		MtimeNs: now, CtimeNs: now, ChunkKiB: source.ChunkKiB, Chunks: source.Chunks, Gen: 1}
	err = s.write(shardOf(parent), put(inodeKey(ino), node), put(dentryKey(parent, name), Dentry{Ino: ino, Type: "f"}))
	if err != nil {
		return nil, err
	}
	return []lmp.Value{ino}, nil
}
