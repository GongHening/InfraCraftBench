// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"errors"

	"lattice.local/meta/internal/kv"
	"lattice.local/meta/internal/lmp"
)

type renamePlan struct {
	sp, dp     uint64
	sn, dn     string
	src, dst   Dentry
	sver, dver uint64
	dstExists  bool
}

func (s *Service) rename(sess string, sp uint64, sn string, dp uint64, dn string) ([]lmp.Value, error) {
	if err := ValidName(sn); err != nil {
		return nil, err
	}
	if err := ValidName(dn); err != nil {
		return nil, err
	}
	if _, _, err := s.getDir(sp); err != nil {
		return nil, err
	}
	if _, _, err := s.getDir(dp); err != nil {
		return nil, err
	}
	src, sver, err := s.getDentry(sp, sn)
	if err != nil {
		return nil, err
	}
	dst, dver, err := s.getDentry(dp, dn)
	dstExists := err == nil
	if err != nil && !errors.Is(err, StNoEnt) {
		return nil, err
	}
	if dstExists && dst.Ino == src.Ino {
		return nil, nil
	}
	if src.Type == "d" {
		if err := s.checkNotAncestor(src.Ino, dp); err != nil {
			return nil, err
		}
	}
	if dstExists {
		switch {
		case src.Type == "f" && dst.Type == "d":
			return nil, StIsDir
		case src.Type == "d" && dst.Type == "f":
			return nil, StNotDir
		case dst.Type == "d":
			empty, err := s.isEmpty(dst.Ino)
			if err != nil {
				return nil, err
			}
			if !empty {
				return nil, StNotEmpty
			}
		}
	}
	plan := renamePlan{sp: sp, sn: sn, dp: dp, dn: dn, src: *src, sver: sver, dstExists: dstExists}
	if dstExists {
		plan.dst, plan.dver = *dst, dver
	}
	return nil, s.applyRename(&plan)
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
		node, _, err := s.getInode(cur)
		if err != nil {
			return err
		}
		cur = node.Parent
	}
	return StLoop
}

// The caller commits the following per-shard mutations as one recoverable decision.
func (s *Service) applyRename(p *renamePlan) error {
	if _, err := s.kv.Txn(shardOf(p.sp), nil, []kv.Mutation{del(dentryKey(p.sp, p.sn))}); err != nil {
		return err
	}
	if _, err := s.kv.Txn(shardOf(p.dp), nil, []kv.Mutation{put(dentryKey(p.dp, p.dn), p.src)}); err != nil {
		return err
	}
	if p.dstExists {
		if p.dst.Type == "d" {
			if _, err := s.kv.Txn(shardOf(p.dst.Ino), nil, []kv.Mutation{del(inodeKey(p.dst.Ino))}); err != nil {
				return err
			}
		} else if err := s.dropLink(p.dst.Ino); err != nil {
			return err
		}
	}
	if p.src.Type != "d" {
		return nil
	}
	moved, _, err := s.getInode(p.src.Ino)
	if err != nil {
		return err
	}
	moved.Parent = p.dp
	moved.CtimeNs = nowNs()
	if _, err = s.kv.Txn(shardOf(moved.Ino), nil, []kv.Mutation{put(inodeKey(moved.Ino), moved)}); err != nil {
		return err
	}
	deltas := map[uint64]int64{p.sp: -1}
	deltas[p.dp]++
	if p.dstExists {
		deltas[p.dp]--
	}
	for parent, delta := range deltas {
		if delta == 0 {
			continue
		}
		node, _, err := s.getDir(parent)
		if err != nil {
			return err
		}
		node.Nlink = uint64(int64(node.Nlink) + delta)
		node.MtimeNs = nowNs()
		if _, err = s.kv.Txn(shardOf(parent), nil, []kv.Mutation{put(inodeKey(parent), node)}); err != nil {
			return err
		}
	}
	return nil
}
