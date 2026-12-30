// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"errors"

	"lattice.local/meta/internal/lmp"
)

func (s *Service) rename(sp uint64, sn string, dp uint64, dn string) ([]lmp.Value, error) {
	src, err := s.getDentry(sp, sn)
	if err != nil {
		return nil, err
	}
	dst, err := s.getDentry(dp, dn) // nil when the name is free
	if err != nil && !errors.Is(err, StNoEnt) {
		return nil, err
	}
	if dst != nil && dst.Ino == src.Ino {
		return nil, nil
	}
	if src.Type == "d" {
		if err = s.checkNotAncestor(src.Ino, dp); err != nil {
			return nil, err
		}
	}
	if dst != nil {
		if err = s.replace(src, dst); err != nil {
			return nil, err
		}
	}
	if err = s.write(shardOf(sp), del(dentryKey(sp, sn))); err != nil {
		return nil, err
	}
	if err = s.write(shardOf(dp), put(dentryKey(dp, dn), src)); err != nil {
		return nil, err
	}
	if src.Type != "d" {
		return nil, nil
	}
	return nil, s.moveSubdirectory(src.Ino, sp, dp, dst != nil)
}

// checkNotAncestor rejects moving a directory below itself by walking the
// parent pointers from the destination parent up to the root.
func (s *Service) checkNotAncestor(moved, dp uint64) error {
	cur := dp
	for depth := 0; depth < 4096; depth++ {
		if cur == moved {
			return StInval
		}
		if cur == RootIno || cur == 0 {
			return nil
		}
		node, err := s.getInode(cur)
		if err != nil {
			return err
		}
		cur = node.Parent
	}
	return StLoop
}

// replace removes what the destination entry of a rename refers to.
func (s *Service) replace(src, dst *Dentry) error {
	if dst.Type != "d" {
		if src.Type == "d" {
			return StNotDir
		}
		return s.dropLink(dst.Ino)
	}
	if src.Type != "d" {
		return StIsDir
	}
	empty, err := s.isEmpty(dst.Ino)
	if err != nil {
		return err
	}
	if !empty {
		return StNotEmpty
	}
	return s.write(shardOf(dst.Ino), del(inodeKey(dst.Ino)))
}

// moveSubdirectory updates the parent of a moved directory and the link counts of both parents. A directory that it
// replaced had counted in the new parent already.
func (s *Service) moveSubdirectory(ino, from, to uint64, replaced bool) error {
	node, err := s.getInode(ino)
	if err != nil {
		return err
	}
	now := nowNs()
	node.Parent = to
	node.CtimeNs = now
	if err = s.write(shardOf(ino), put(inodeKey(ino), node)); err != nil {
		return err
	}
	deltas := map[uint64]int{from: -1}
	if !replaced {
		deltas[to]++
	}
	for parent, delta := range deltas {
		if delta == 0 {
			continue
		}
		above, err := s.getDir(parent)
		if err != nil {
			return err
		}
		above.Nlink = uint64(int64(above.Nlink) + int64(delta))
		above.MtimeNs = now
		if err = s.write(shardOf(parent), put(inodeKey(parent), above)); err != nil {
			return err
		}
	}
	return nil
}
