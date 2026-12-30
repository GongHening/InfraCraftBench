// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package sweep deletes containers that nothing refers to any more. The scheduler deletes
// what it retires; this covers the containers that appear outside of its view: chunks of
// abandoned uploads, a client's late retry of a chunk, copies whose repair or restore was
// interrupted, and everything on a node that returns after its data was placed elsewhere.
package sweep

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	"tidewater/meta/internal/chunkclient"
	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/state"
)

const inventoryTimeout = 10 * time.Second

var errSettled = errors.New("upload is settled")

type container struct {
	node string
	chunkclient.StoredContainer
}

// Sweeper compares the inventories of the chunk nodes with the replicated metadata.
type Sweeper struct {
	core   *cluster.Core
	expiry time.Duration // age at which an upload can no longer be committed
	grace  time.Duration // how long a container must have been unreferenced
	pause  time.Duration
	since  map[container]time.Time // when a container was first seen unreferenced
}

// New reads the deadlines from the inventory.
func New(core *cluster.Core) *Sweeper {
	grace := core.Inv.Duration("garbage_deadline_s", 15*time.Minute) / 2
	return &Sweeper{
		core:   core,
		expiry: core.Inv.Duration("upload_expiry_s", 24*time.Hour),
		grace:  grace,
		pause:  min(max(grace/3, time.Second), time.Minute),
		since:  map[container]time.Time{},
	}
}

// Run sweeps for as long as the process lives; it only acts on the primary.
func (s *Sweeper) Run() {
	for {
		time.Sleep(s.pause)
		if !s.core.IsPrimary() {
			clear(s.since)
			continue
		}
		s.expireUploads()
		s.sweep(s.inventories())
	}
}

// expireUploads ends uploads that were never committed. The decision is logged, so a late
// commit gets the same answer from every later primary.
func (s *Sweeper) expireUploads() {
	if s.core.MigrationBlock() != nil {
		return // a 1.4 standby cannot follow the log past this record
	}
	for _, id := range s.core.State.StaleUploads(time.Now().Add(-s.expiry).UnixMilli()) {
		_, err := s.core.Mutate(state.RecUploadExpire, func() (any, error) {
			if up, ok := s.core.State.Upload(id); !ok || up.Committed {
				return nil, errSettled
			}
			return state.UploadExpire{UploadID: id}, nil
		})
		if err != nil && !errors.Is(err, errSettled) {
			log.Printf("expiring upload %d: %v", id, err)
			return
		}
	}
}

// inventories lists the containers of all nodes that answer in time.
func (s *Sweeper) inventories() []container {
	ctx, cancel := context.WithTimeout(context.Background(), inventoryTimeout)
	defer cancel()
	var (
		wg  sync.WaitGroup
		mu  sync.Mutex
		all []container
	)
	for _, node := range s.core.Inv.ByRole("chunk") {
		if !s.core.NodeUp(node.ID) {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			inventory, err := s.core.Chunks.StorageInventory(ctx, node.ID)
			if err != nil {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			for _, stored := range inventory.Containers {
				all = append(all, container{node.ID, stored})
			}
		}()
	}
	wg.Wait()
	return all
}

// sweep deletes the containers that were already unreferenced a grace period ago.
func (s *Sweeper) sweep(stored []container) {
	since := map[container]time.Time{}
	for _, c := range stored {
		if s.referenced(c) {
			continue
		}
		first, seen := s.since[c]
		if !seen {
			first = time.Now()
		}
		if time.Since(first) < s.grace || !s.remove(c) {
			since[c] = first
		}
	}
	s.since = since
}

// referenced reports whether a container has to stay: a layout or plan names it, or it can
// still become part of one. Files that failed verification belong to the scrubber, and
// identifiers that this cluster never allocated are left alone.
func (s *Sweeper) referenced(c container) bool {
	obj, exists := s.core.State.Object(c.ObjectID)
	switch {
	case c.Kind != chunkclient.KindReplica && c.Kind != chunkclient.KindFragment:
		return true
	case !exists:
		return !s.core.State.Forgotten(c.ObjectID)
	case !obj.Live:
		return true // the scheduler is deleting it
	case c.Kind == chunkclient.KindReplica:
		return obj.HasReplica(c.node, c.ChunkIndex, c.ReplicaCycle)
	default:
		return obj.HasFragment(c.node, c.StripeIndex, c.Generation, c.FragIndex)
	}
}

func (s *Sweeper) remove(c container) bool {
	release, free := s.core.TryMaintain(c.ObjectID)
	if !free {
		return false
	}
	defer release()
	// A repair writes its copy before the layout names it, and it has ended by now.
	if s.referenced(c) {
		return true
	}
	_, epoch, _ := s.core.Role()
	var err error
	if c.Kind == chunkclient.KindReplica {
		err = s.core.Chunks.DeleteReplica(c.node, c.ObjectID, c.ChunkIndex, epoch, c.ReplicaCycle)
	} else {
		err = s.core.Chunks.DeleteFragment(c.node, c.ObjectID, c.StripeIndex, int(c.FragIndex), c.Generation, epoch)
	}
	if err != nil {
		log.Printf("deleting an unreferenced container on %s: %v", c.node, err)
	}
	return err == nil
}
