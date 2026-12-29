// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package migrate is the ec-migrate prototype: it converts cold replicated objects
// into RS(6,3) stripes. It is disabled unless the member's inventory entry sets
// features.ec_migrate.
//
// TODO(storage-ops): budgets, rack awareness, rollback. Tracked in TW-1182.
package migrate

import (
	"fmt"
	"log"
	"strconv"
	"sync"
	"time"

	"tidewater/meta/internal/chunkclient"
	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/placement"
	"tidewater/meta/internal/state"
)

const (
	tick      = 2 * time.Second
	batch     = 4
	dataCount = 6
	fragments = 9
)

// Scheduler picks cold objects and drives their encoding.
type Scheduler struct {
	core      *cluster.Core
	coldAfter time.Duration
	mu        sync.Mutex
	forced    map[uint64]bool
	busy      map[uint64]bool
}

// New reads the coldness threshold from the inventory.
func New(core *cluster.Core) *Scheduler {
	return &Scheduler{
		core:      core,
		coldAfter: core.Inv.Duration("cold_after_s", 7*24*time.Hour),
		forced:    map[uint64]bool{},
		busy:      map[uint64]bool{},
	}
}

// Enabled reports whether this member's inventory entry turns the prototype on.
func (s *Scheduler) Enabled() bool {
	return s.core.Self.Features["ec_migrate"]
}

// Force queues an object regardless of its last access time.
func (s *Scheduler) Force(id uint64) error {
	if !s.Enabled() {
		return &cluster.APIError{Status: 409, Code: "MIGRATION_PAUSED", Message: "ec_migrate is not enabled for this member", Definite: true}
	}
	obj, ok := s.core.State.Object(id)
	if !ok {
		return &cluster.APIError{Status: 404, Code: "OBJECT_GONE", Message: "unknown object", Definite: true}
	}
	if !obj.Live || obj.State != state.Replicated {
		return &cluster.APIError{Status: 409, Code: "INVALID_STATE", Message: "object is " + obj.State, Definite: true}
	}
	s.mu.Lock()
	s.forced[id] = true
	s.mu.Unlock()
	return nil
}

// Run is the scheduling loop; it only acts on the primary.
func (s *Scheduler) Run() {
	for {
		time.Sleep(tick)
		if !s.core.IsPrimary() || !s.Enabled() {
			continue
		}
		for _, obj := range s.pick() {
			go s.migrate(obj)
		}
	}
}

func (s *Scheduler) pick() []*state.Object {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*state.Object
	for _, obj := range s.core.State.Objects() {
		if len(out) >= batch {
			break
		}
		if s.busy[obj.ID] || !obj.Live || obj.State != state.Replicated || obj.Size == 0 {
			continue
		}
		last := time.UnixMilli(obj.CommittedMS)
		if t, ok := s.core.LastAccess(obj.ID); ok && t.After(last) {
			last = t
		}
		if !s.forced[obj.ID] && now.Sub(last) < s.coldAfter {
			continue
		}
		delete(s.forced, obj.ID)
		s.busy[obj.ID] = true
		out = append(out, obj)
	}
	return out
}

func (s *Scheduler) done(id uint64) {
	s.mu.Lock()
	delete(s.busy, id)
	s.mu.Unlock()
}

func (s *Scheduler) migrate(obj *state.Object) {
	defer s.done(obj.ID)
	_, epoch, _ := s.core.Role()
	stripes, err := s.plan(obj)
	if err != nil {
		log.Printf("ec-migrate %d: plan: %v", obj.ID, err)
		return
	}
	if _, err := s.core.Mutate(state.RecLayoutSet, func() (any, error) {
		return state.LayoutSet{ObjectID: obj.ID, State: state.Encoding, Stripes: stripes, AtMS: time.Now().UnixMilli()}, nil
	}); err != nil {
		log.Printf("ec-migrate %d: record plan: %v", obj.ID, err)
		return
	}
	for _, st := range stripes {
		if err := s.encodeStripe(obj, st, epoch); err != nil {
			log.Printf("ec-migrate %d stripe %d: %v; returning object to REPLICATED", obj.ID, st.Index, err)
			s.revert(obj.ID)
			return
		}
	}
	// Every coordinator confirmed its fragments: switch readers to the stripes and
	// release the replicas.
	replicas := make([][]string, len(obj.Chunks))
	for i := range replicas {
		replicas[i] = []string{}
	}
	if _, err := s.core.Mutate(state.RecLayoutSet, func() (any, error) {
		return state.LayoutSet{ObjectID: obj.ID, State: state.ReplicasReclaimed, Replicas: replicas, AtMS: time.Now().UnixMilli()}, nil
	}); err != nil {
		log.Printf("ec-migrate %d: record reclaim: %v", obj.ID, err)
		return
	}
	for _, ch := range obj.Chunks {
		for _, node := range ch.Replicas {
			if err := s.core.Chunks.DeleteReplica(node, obj.ID, ch.Index, epoch); err != nil {
				log.Printf("ec-migrate %d: reclaim chunk %d on %s: %v", obj.ID, ch.Index, node, err)
			}
		}
	}
}

func (s *Scheduler) plan(obj *state.Object) ([]state.StripeSet, error) {
	var stripes []state.StripeSet
	for first := 0; first < len(obj.Chunks); first += dataCount {
		cands := placement.FromInventory(s.core.Inv, s.core.NodeUp, s.core.UsedBytes)
		nodes, err := placement.Fragments(cands, fragments)
		if err != nil {
			return nil, err
		}
		for _, n := range nodes {
			s.core.PlanBytes(n, state.ChunkSize)
		}
		stripes = append(stripes, state.StripeSet{Index: uint32(first / dataCount), Generation: 1, Nodes: nodes})
	}
	return stripes, nil
}

func (s *Scheduler) encodeStripe(obj *state.Object, st state.StripeSet, epoch uint64) error {
	req := chunkclient.EncodeRequest{
		ObjectID:   strconv.FormatUint(obj.ID, 10),
		ObjectSize: strconv.FormatUint(obj.Size, 10),
		Stripe:     st.Index,
		Generation: st.Generation,
	}
	first := int(st.Index) * dataCount
	for i := first; i < first+dataCount && i < len(obj.Chunks); i++ {
		ch := obj.Chunks[i]
		ec := chunkclient.EncodeChunk{Index: ch.Index, Length: ch.Length, CRC32C: ch.CRC32C}
		for _, r := range ch.Replicas {
			url, err := s.core.Chunks.URL(r)
			if err != nil {
				return err
			}
			ec.Sources = append(ec.Sources, chunkclient.Source{Node: r, URL: url})
		}
		req.Chunks = append(req.Chunks, ec)
	}
	if len(req.Chunks) == 0 || len(req.Chunks[0].Sources) == 0 {
		return fmt.Errorf("stripe has no readable chunks")
	}
	for pos, node := range st.Nodes {
		url, err := s.core.Chunks.URL(node)
		if err != nil {
			return err
		}
		req.Targets = append(req.Targets, chunkclient.EncodeTarget{FragIndex: pos, Node: node, URL: url})
	}
	coordinator := req.Chunks[0].Sources[0].Node
	return s.core.Chunks.Encode(coordinator, req, epoch)
}

func (s *Scheduler) revert(id uint64) {
	if _, err := s.core.Mutate(state.RecLayoutSet, func() (any, error) {
		return state.LayoutSet{ObjectID: id, State: state.Replicated, Stripes: []state.StripeSet{}, AtMS: time.Now().UnixMilli()}, nil
	}); err != nil {
		log.Printf("ec-migrate %d: revert: %v", id, err)
	}
}
