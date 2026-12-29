// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"errors"
	"log"
	"sync"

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

// singleShard reports whether every key the rename modifies lives on one shard.
// A moved file's inode is not modified; a moved directory's parent pointer is.
func (p *renamePlan) singleShard() bool {
	shard := shardOf(p.sp)
	if shardOf(p.dp) != shard {
		return false
	}
	if p.src.Type == "d" && shardOf(p.src.Ino) != shard {
		return false
	}
	if p.dstExists && shardOf(p.dst.Ino) != shard {
		return false
	}
	return true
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
	if plan.singleShard() {
		return nil, s.renameLocal(&plan)
	}
	return nil, s.renameDistributed(&plan)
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

func (s *Service) renameLocal(p *renamePlan) error {
	shard := shardOf(p.sp)
	for attempt := 0; attempt < 4; attempt++ {
		conds := []kv.Cond{{Key: dentryKey(p.sp, p.sn), Expect: p.sver}}
		muts := []kv.Mutation{del(dentryKey(p.sp, p.sn)), put(dentryKey(p.dp, p.dn), Dentry{Ino: p.src.Ino, Type: p.src.Type})}
		if p.dstExists {
			conds = append(conds, kv.Cond{Key: dentryKey(p.dp, p.dn), Expect: p.dver})
			node, ver, err := s.getInode(p.dst.Ino)
			if err != nil {
				return err
			}
			conds = append(conds, kv.Cond{Key: inodeKey(node.Ino), Expect: ver})
			if node.IsDir() {
				muts = append(muts, del(inodeKey(node.Ino)))
			} else {
				muts = append(muts, s.dropLinkMutations(node)...)
			}
		} else {
			conds = append(conds, kv.Cond{Key: dentryKey(p.dp, p.dn), Expect: kv.ExpectAbsent})
		}
		if p.src.Type == "d" {
			moved, ver, err := s.getInode(p.src.Ino)
			if err != nil {
				return err
			}
			moved.Parent = p.dp
			moved.CtimeNs = nowNs()
			conds = append(conds, kv.Cond{Key: inodeKey(moved.Ino), Expect: ver})
			muts = append(muts, put(inodeKey(moved.Ino), moved))
			deltas := map[uint64]int64{p.sp: -1}
			deltas[p.dp]++
			if p.dstExists {
				deltas[p.dp]--
			}
			for parent, delta := range deltas {
				if delta == 0 {
					continue
				}
				pnode, pver, err := s.getDir(parent)
				if err != nil {
					return err
				}
				pnode.Nlink = uint64(int64(pnode.Nlink) + delta)
				pnode.MtimeNs = nowNs()
				conds = append(conds, kv.Cond{Key: inodeKey(parent), Expect: pver})
				muts = append(muts, put(inodeKey(parent), pnode))
			}
		}
		_, err := s.kv.Txn(shard, conds, muts)
		var cf *kv.ConditionFailed
		if errors.As(err, &cf) {
			if cf.Index == 0 {
				return StNoEnt
			}
			// The target or a parent changed underneath us; re-read the target and retry.
			fresh, ver, derr := s.getDentry(p.dp, p.dn)
			switch {
			case derr == nil:
				p.dst, p.dver, p.dstExists = *fresh, ver, true
			case errors.Is(derr, StNoEnt):
				p.dstExists = false
			default:
				return derr
			}
			continue
		}
		return err
	}
	return StRetry
}

// renameDistributed handles renames whose keys span shards. Since 0.8 the two
// entry updates are issued in parallel, which halved checkpoint promotion
// latency; a half that landed is rolled back when the other half fails.
func (s *Service) renameDistributed(p *renamePlan) error {
	entry := Dentry{Ino: p.src.Ino, Type: p.src.Type}
	dstCond := kv.Cond{Key: dentryKey(p.dp, p.dn), Expect: kv.ExpectAbsent}
	if p.dstExists {
		dstCond.Expect = p.dver
	}
	var wg sync.WaitGroup
	var putErr, delErr error
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, putErr = s.kv.Txn(shardOf(p.dp), []kv.Cond{dstCond}, []kv.Mutation{put(dentryKey(p.dp, p.dn), entry)})
	}()
	go func() {
		defer wg.Done()
		_, delErr = s.kv.Txn(shardOf(p.sp), []kv.Cond{{Key: dentryKey(p.sp, p.sn), Expect: p.sver}},
			[]kv.Mutation{del(dentryKey(p.sp, p.sn))})
	}()
	wg.Wait()
	if putErr != nil || delErr != nil {
		if putErr == nil {
			undo := del(dentryKey(p.dp, p.dn))
			if p.dstExists {
				undo = put(dentryKey(p.dp, p.dn), p.dst)
			}
			if _, err := s.kv.Txn(shardOf(p.dp), nil, []kv.Mutation{undo}); err != nil {
				log.Printf("ns: rename rollback of %s failed: %v", dentryKey(p.dp, p.dn), err)
			}
		}
		if delErr == nil {
			if _, err := s.kv.Txn(shardOf(p.sp), nil, []kv.Mutation{put(dentryKey(p.sp, p.sn), entry)}); err != nil {
				log.Printf("ns: rename rollback of %s failed: %v", dentryKey(p.sp, p.sn), err)
			}
		}
		switch {
		case kv.IsConditionFailed(delErr):
			return StNoEnt
		case kv.IsConditionFailed(putErr):
			return StExists
		case delErr != nil:
			return delErr
		default:
			return putErr
		}
	}
	if p.src.Type == "d" {
		if err := s.setParent(p.src.Ino, p.dp); err != nil {
			log.Printf("ns: rename: parent pointer of %d not updated: %v", p.src.Ino, err)
		}
	}
	if p.dstExists {
		if p.dst.Type == "d" {
			if _, err := s.kv.Txn(shardOf(p.dst.Ino), nil, []kv.Mutation{del(inodeKey(p.dst.Ino))}); err != nil {
				log.Printf("ns: rename: removing replaced directory %d: %v", p.dst.Ino, err)
			}
		} else if err := s.dropLink(p.dst.Ino); err != nil {
			log.Printf("ns: rename: releasing replaced inode %d: %v", p.dst.Ino, err)
		}
	}
	return nil
}

func (s *Service) setParent(ino, parent uint64) error {
	for attempt := 0; attempt < 4; attempt++ {
		node, ver, err := s.getInode(ino)
		if err != nil {
			return err
		}
		node.Parent = parent
		node.CtimeNs = nowNs()
		_, err = s.kv.Txn(shardOf(ino), []kv.Cond{{Key: inodeKey(ino), Expect: ver}}, []kv.Mutation{put(inodeKey(ino), node)})
		if kv.IsConditionFailed(err) {
			continue
		}
		return err
	}
	return StRetry
}
