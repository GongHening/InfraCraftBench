package ns

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"lattice.local/meta/internal/kv"
	"lattice.local/meta/internal/lmp"
)

func (s *Service) requireSession(sess string) error {
	_, err := s.kv.Get(sessionShard(sess), sessionKey(sess))
	if errors.Is(err, kv.ErrNotFound) {
		return StNoSession
	}
	return err
}

func (s *Service) scanAll(shard int, prefix string) ([]kv.Item, error) {
	var all []kv.Item
	cursor := ""
	for {
		items, more, err := s.kv.Scan(shard, prefix, cursor, 512)
		if err != nil {
			return nil, err
		}
		all = append(all, items...)
		if !more {
			return all, nil
		}
		cursor = items[len(items)-1].Key
	}
}

// ActiveSessions reads the registered leases, which metadata retires using
// monotonic expiry checks.
func (s *Service) ActiveSessions() (int, error) {
	total := 0
	for shard := 0; shard < NumShards; shard++ {
		items, err := s.scanAll(shard, "s/")
		if err != nil {
			return 0, err
		}
		total += len(items)
	}
	return total, nil
}

func handleKey(sess string, id uint64) string { return fmt.Sprintf("h/%s/%016x", sess, id) }

func (s *Service) handleInode(sess string, id uint64) (handle, *Inode, error) {
	var held handle
	if err := s.requireSession(sess); err != nil {
		return held, nil, err
	}
	item, err := s.kv.Get(sessionShard(sess), handleKey(sess, id))
	if errors.Is(err, kv.ErrNotFound) {
		return held, nil, StStale
	}
	if err != nil {
		return held, nil, err
	}
	if err = json.Unmarshal(item.Value, &held); err != nil {
		return held, nil, err
	}
	node, _, err := s.getInode(held.Ino)
	if errors.Is(err, StNoEnt) {
		return held, nil, StStale
	}
	return held, node, err
}

func (s *Service) open(sess string, ino, flags uint64) ([]lmp.Value, error) {
	if err := s.requireSession(sess); err != nil {
		return nil, err
	}
	node, _, err := s.getInode(ino)
	if err != nil {
		return nil, err
	}
	write := flags&(OpenWrite|OpenRDWR) != 0
	if node.IsDir() && write {
		return nil, StIsDir
	}
	s.mu.Lock()
	s.nextHandle++
	id := s.nextHandle
	s.mu.Unlock()
	held := handle{Ino: ino, Session: sess, Write: write}
	shard := shardOf(ino)
	if write {
		lease := WriteLease{Session: sess, Handle: id, Count: 0}
		item, e := s.kv.Get(shard, leaseKey(ino))
		if e == nil {
			if e = json.Unmarshal(item.Value, &lease); e != nil {
				return nil, e
			}
			if lease.Session != sess {
				return nil, StBusy
			}
		} else if !errors.Is(e, kv.ErrNotFound) {
			return nil, e
		}
		lease.Count++
		if _, e = s.kv.Txn(shard, nil, []kv.Mutation{put(leaseKey(ino), lease)}); e != nil {
			return nil, e
		}
		if flags&OpenTrunc != 0 {
			if err = s.retireChunks(node.Chunks, nil); err != nil {
				return nil, err
			}
			node.Size = 0
			node.Chunks = nil
			node.MtimeNs = nowNs()
			node.Gen++
		}
	}
	node.OpenCount++
	if _, err = s.kv.Txn(shard, nil, []kv.Mutation{put(inodeKey(ino), node)}); err != nil {
		return nil, err
	}
	if _, err = s.kv.Txn(sessionShard(sess), nil, []kv.Mutation{put(handleKey(sess, id), held)}); err != nil {
		return nil, err
	}
	return []lmp.Value{AttrList(node), id, chunkList(node.Chunks), sess}, nil
}

func (s *Service) release(key string, held handle) error {
	shard := shardOf(held.Ino)
	node, _, err := s.getInode(held.Ino)
	if err != nil {
		return err
	}
	if held.Write {
		if err = s.retireIntents(held.Session, key); err != nil {
			return err
		}
		item, err := s.kv.Get(shard, leaseKey(held.Ino))
		if err != nil {
			return err
		}
		var lease WriteLease
		if err = json.Unmarshal(item.Value, &lease); err != nil {
			return err
		}
		if lease.Session != held.Session || lease.Count == 0 {
			return StStale
		}
		lease.Count--
		m := del(leaseKey(held.Ino))
		if lease.Count > 0 {
			m = put(leaseKey(held.Ino), lease)
		}
		if _, err = s.kv.Txn(shard, nil, []kv.Mutation{m}); err != nil {
			return err
		}
	}
	if node.OpenCount == 0 {
		return StStale
	}
	node.OpenCount--
	m := put(inodeKey(node.Ino), node)
	if node.OpenCount == 0 && node.Nlink == 0 {
		if err = s.retireChunks(node.Chunks, nil); err != nil {
			return err
		}
		m = del(inodeKey(node.Ino))
	}
	if _, err = s.kv.Txn(shard, nil, []kv.Mutation{m}); err != nil {
		return err
	}
	_, err = s.kv.Txn(sessionShard(held.Session), nil, []kv.Mutation{del(key)})
	return err
}

func (s *Service) closeHandle(sess string, id uint64) ([]lmp.Value, error) {
	held, _, err := s.handleInode(sess, id)
	if err != nil {
		return nil, err
	}
	return nil, s.release(handleKey(sess, id), held)
}

func (s *Service) sessionClose(id string) ([]lmp.Value, error) {
	items, err := s.scanAll(sessionShard(id), "h/"+id+"/")
	if err != nil {
		return nil, err
	}
	for _, item := range items {
		var held handle
		if err = json.Unmarshal(item.Value, &held); err != nil {
			return nil, err
		}
		if err = s.release(item.Key, held); err != nil {
			return nil, err
		}
	}
	staged, err := s.scanAll(sessionShard(id), "staged/"+id+"/")
	if err != nil {
		return nil, err
	}
	for _, item := range staged {
		var stage string
		if err = json.Unmarshal(item.Value, &stage); err != nil {
			return nil, err
		}
		if err = s.removeStage(stage, true); err != nil {
			return nil, err
		}
	}
	_, err = s.kv.Txn(sessionShard(id), nil, []kv.Mutation{del(sessionKey(id))})
	return nil, err
}

type renewalObservation struct {
	version uint64
	since   time.Time
}

// A session expires only after the same persisted renewal version has been
// observed for a whole lease and grace interval on one local monotonic clock.
// Re-check under the transaction that releases its handles and locks.
func (s *Service) monitorSessions() {
	observed := map[string]renewalObservation{}
	lease := time.Duration(s.inv.Params.LeaseMs+s.inv.Params.LeaseGraceMs) * time.Millisecond
	for range time.Tick(500 * time.Millisecond) {
		for shard := 0; shard < NumShards; shard++ {
			items, err := s.scanAll(shard, "s/")
			if err != nil {
				continue
			}
			alive := map[string]bool{}
			for _, item := range items {
				id := item.Key[2:]
				alive[id] = true
				prior, ok := observed[id]
				if !ok || prior.version != item.Version {
					observed[id] = renewalObservation{item.Version, time.Now()}
					continue
				}
				if time.Since(prior.since) < lease {
					continue
				}
				err = s.base.Atomic(func(view kv.Store) error {
					local := Service{serviceState: s.serviceState, kv: view}
					now, e := view.Get(shard, item.Key)
					if errors.Is(e, kv.ErrNotFound) {
						return nil
					}
					if e != nil {
						return e
					}
					if now.Version != prior.version {
						return nil
					}
					_, e = local.sessionClose(id)
					return e
				})
				if err != nil {
					log.Printf("expire session %s: %v", id, err)
				}
			}
			for id := range observed {
				if sessionShard(id) == shard && !alive[id] {
					delete(observed, id)
				}
			}
		}
	}
}

// Release only references dropped by this layout change. A durable tombstone
// can never point to a shared ID, including while a collector is suspended.
func (s *Service) retireChunks(old, live []ChunkRef) error {
	keep := map[string]bool{}
	for _, ref := range live {
		keep[ref.ID] = true
	}
	for _, ref := range old {
		if keep[ref.ID] {
			continue
		}
		last, err := s.changeOwners(ref, false)
		if err != nil {
			return err
		}
		if !last {
			continue
		}
		shard := int(fnv32(ref.ID) % NumShards)
		_, err = s.kv.Txn(shard, nil, []kv.Mutation{put("g/chunk/"+ref.ID, Tombstone{Chunks: []ChunkRef{ref}})})
		if err != nil {
			return err
		}
	}
	return nil
}
