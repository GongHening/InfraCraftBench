// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"encoding/json"
	"errors"
	"log"
	"time"

	"lattice.local/meta/internal/kv"
	"lattice.local/meta/internal/lmp"
)

type handle struct {
	Ino     uint64 `json:"ino"`
	Session string `json:"session"`
	Write   bool   `json:"write"`
}

// ---- sessions ----

func (s *Service) sessionOpen(client string) ([]lmp.Value, error) {
	id := randomID(12)
	rec := Session{ID: id, Client: client, LeaseMs: s.leaseMs, RenewedUnixMs: time.Now().UnixMilli(), Meta: s.ID}
	if err := s.write(hashShard(id), put(sessionKey(id), rec)); err != nil {
		return nil, err
	}
	return []lmp.Value{id, uint64(s.leaseMs)}, nil
}

// sessionRenew writes the session record again. Its new version is what counts as the renewal, see monitorSessions.
func (s *Service) sessionRenew(id string) ([]lmp.Value, error) {
	var rec Session
	err := s.load(hashShard(id), sessionKey(id), &rec)
	if errors.Is(err, StNoEnt) {
		return nil, StNoSession
	}
	if err != nil {
		return nil, err
	}
	rec.RenewedUnixMs = time.Now().UnixMilli()
	rec.Meta = s.ID
	if err = s.write(hashShard(id), put(sessionKey(id), rec)); err != nil {
		return nil, err
	}
	return []lmp.Value{uint64(s.leaseMs)}, nil
}

func (s *Service) requireSession(sess string) error {
	_, err := s.kv.Get(hashShard(sess), sessionKey(sess))
	if errors.Is(err, kv.ErrNotFound) {
		return StNoSession
	}
	return err
}

// sessionClose ends a session with everything it owns: handles, write leases, uncommitted chunks and stages.
func (s *Service) sessionClose(id string) ([]lmp.Value, error) {
	shard := hashShard(id)
	handles, err := s.scanAll(shard, "h/"+id+"/")
	if err != nil {
		return nil, err
	}
	for _, row := range handles {
		var held handle
		if err = json.Unmarshal(row.Value, &held); err != nil {
			return nil, err
		}
		if err = s.release(row.Key, held); err != nil {
			return nil, err
		}
	}
	stages, err := s.scanAll(shard, "staged/"+id+"/")
	if err != nil {
		return nil, err
	}
	for _, row := range stages {
		var stage string
		if err = json.Unmarshal(row.Value, &stage); err != nil {
			return nil, err
		}
		if err = s.removeStage(stage, true); err != nil {
			return nil, err
		}
	}
	return nil, s.write(shard, del(sessionKey(id)))
}

// ActiveSessions counts the sessions that have neither ended nor expired.
func (s *Service) ActiveSessions() (int, error) {
	total := 0
	for shard := 0; shard < NumShards; shard++ {
		rows, err := s.scanAll(shard, "s/")
		if err != nil {
			return 0, err
		}
		total += len(rows)
	}
	return total, nil
}

type renewalObservation struct {
	version uint64
	since   time.Time
}

// A session expires only after the same persisted renewal version has been
// observed for a whole lease and grace interval on one local monotonic clock.
// The transaction that ends the session checks the version again, so that a
// renewal through another server wins, however long this one was stopped.
func (s *Service) monitorSessions() {
	observed := map[string]renewalObservation{}
	lease := time.Duration(s.inv.Params.LeaseMs+s.inv.Params.LeaseGraceMs) * time.Millisecond
	for range time.Tick(500 * time.Millisecond) {
		for shard := 0; shard < NumShards; shard++ {
			rows, err := s.scanAll(shard, "s/")
			if err != nil {
				continue
			}
			alive := map[string]bool{}
			for _, row := range rows {
				id := row.Key[len("s/"):]
				alive[id] = true
				prior, ok := observed[id]
				if !ok || prior.version != row.Version {
					observed[id] = renewalObservation{row.Version, time.Now()}
					continue
				}
				if time.Since(prior.since) < lease {
					continue
				}
				if err = s.expireSession(id, prior.version); err != nil {
					log.Printf("ns: expire session %s: %v", id, err)
				}
			}
			for id := range observed {
				if hashShard(id) == shard && !alive[id] {
					delete(observed, id)
				}
			}
		}
	}
}

// expireSession ends a session unless it was renewed after the given version.
func (s *Service) expireSession(id string, version uint64) error {
	return s.base.Atomic(func(view kv.Store) error {
		row, err := view.Get(hashShard(id), sessionKey(id))
		if errors.Is(err, kv.ErrNotFound) || err == nil && row.Version != version {
			return nil
		}
		if err != nil {
			return err
		}
		local := Service{serviceState: s.serviceState, kv: view}
		_, err = local.sessionClose(id)
		return err
	})
}

// ---- handles ----

func (s *Service) getHandle(sess string, id uint64) (handle, error) {
	var held handle
	if err := s.requireSession(sess); err != nil {
		return held, err
	}
	err := s.load(hashShard(sess), handleKey(sess, id), &held)
	if errors.Is(err, StNoEnt) {
		return held, StStale
	}
	return held, err
}

func (s *Service) handleInode(sess string, id uint64) (handle, *Inode, error) {
	held, err := s.getHandle(sess, id)
	if err != nil {
		return held, nil, err
	}
	node, err := s.getInode(held.Ino)
	if errors.Is(err, StNoEnt) {
		return held, nil, StStale
	}
	return held, node, err
}

// open registers a handle with the session. A write handle also takes the write lease of the file, which belongs to
// one session at a time. Handles on a file pin it, handles on a directory do not.
func (s *Service) open(sess string, ino, flags uint64) ([]lmp.Value, error) {
	node, err := s.getInode(ino)
	if err != nil {
		return nil, err
	}
	write := flags&(OpenWrite|OpenRDWR) != 0
	if node.IsDir() && write {
		return nil, StIsDir
	}
	shard := shardOf(ino)
	if write {
		lease := WriteLease{Session: sess}
		if err = s.load(shard, leaseKey(ino), &lease); err != nil && !errors.Is(err, StNoEnt) {
			return nil, err
		}
		if lease.Session != sess {
			return nil, StBusy
		}
		lease.Count++
		if err = s.write(shard, put(leaseKey(ino), lease)); err != nil {
			return nil, err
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
	if !node.IsDir() {
		node.OpenCount++
		if err = s.write(shard, put(inodeKey(ino), node)); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	s.nextHandle++
	id := s.nextHandle
	s.mu.Unlock()
	if err = s.write(hashShard(sess), put(handleKey(sess, id), handle{Ino: ino, Session: sess, Write: write})); err != nil {
		return nil, err
	}
	return []lmp.Value{AttrList(node), id, chunkList(node.Chunks), sess}, nil
}

func (s *Service) closeHandle(sess string, id uint64) ([]lmp.Value, error) {
	held, err := s.getHandle(sess, id)
	if err != nil {
		return nil, err
	}
	return nil, s.release(handleKey(sess, id), held)
}

// release gives up a handle with its share of the write lease and the chunks that it never committed.
func (s *Service) release(key string, held handle) error {
	if err := s.write(hashShard(held.Session), del(key)); err != nil {
		return err
	}
	node, err := s.getInode(held.Ino)
	if errors.Is(err, StNoEnt) {
		return nil // a directory that was removed while it was open
	}
	if err != nil || node.IsDir() {
		return err
	}
	if held.Write {
		if err = s.retireIntents(held.Session, key); err != nil {
			return err
		}
		if err = s.releaseLease(held); err != nil {
			return err
		}
	}
	if node.OpenCount == 0 {
		return StStale
	}
	node.OpenCount--
	return s.settle(node)
}

func (s *Service) releaseLease(held handle) error {
	shard, key := shardOf(held.Ino), leaseKey(held.Ino)
	var lease WriteLease
	if err := s.load(shard, key, &lease); err != nil {
		return err
	}
	if lease.Session != held.Session || lease.Count == 0 {
		return StStale
	}
	lease.Count--
	if lease.Count == 0 {
		return s.write(shard, del(key))
	}
	return s.write(shard, put(key, lease))
}

// leased reports whether a session has the file open for writing.
func (s *Service) leased(ino uint64) (bool, error) {
	_, err := s.kv.Get(shardOf(ino), leaseKey(ino))
	if errors.Is(err, kv.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}
