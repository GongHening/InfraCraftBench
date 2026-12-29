// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package migrate drives crash-recoverable transitions between replicated and EC layouts.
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
	tick      = 250 * time.Millisecond
	batch     = 4
	dataCount = 6
	fragments = 9
)

// Scheduler picks cold objects and drives their encoding.
type Scheduler struct {
	core         *cluster.Core
	coldAfter    time.Duration
	rollbackHold time.Duration
	hotReads     int
	mu           sync.Mutex
	forced       map[uint64]bool
	busy         map[uint64]bool
	retryAt      map[uint64]time.Time
}

// New reads the coldness threshold from the inventory.
func New(core *cluster.Core) *Scheduler {
	return &Scheduler{
		core:         core,
		coldAfter:    core.Inv.Duration("cold_after_s", 7*24*time.Hour),
		rollbackHold: core.Inv.Duration("rollback_hold_s", 30*time.Minute),
		hotReads:     int(core.Inv.Config["hot_reads_per_60s"]),
		forced:       map[uint64]bool{},
		busy:         map[uint64]bool{},
		retryAt:      map[uint64]time.Time{},
	}
}

// Enabled reads the cluster setting from the replicated state machine.
func (s *Scheduler) Enabled() bool {
	setting, _ := s.core.State.Migration()
	return setting == "running"
}

// Force queues an object regardless of its last access time.
func (s *Scheduler) Force(id uint64) error {
	if !s.Enabled() {
		return &cluster.APIError{Status: 409, Code: "MIGRATION_PAUSED", Message: "migration is paused", Definite: true}
	}
	if s.core.MigrationBlock() != nil {
		return &cluster.APIError{Status: 409, Code: "MIGRATION_BLOCKED", Message: "standby is incompatible", Definite: true}
	}
	obj, ok := s.core.State.Object(id)
	if !ok {
		return &cluster.APIError{Status: 404, Code: "OBJECT_GONE", Message: "unknown object", Definite: true}
	}
	if !obj.Live || obj.State != state.Replicated {
		return &cluster.APIError{Status: 409, Code: "INVALID_STATE", Message: "object is " + obj.State, Definite: true}
	}
	if s.rollbackHeld(obj, time.Now()) {
		return &cluster.APIError{Status: 409, Code: "MIGRATION_BLOCKED", Message: "object is in its rollback hold period", Definite: true}
	}
	if !beneficial(obj) {
		return &cluster.APIError{Status: 409, Code: "NOT_BENEFICIAL", Message: "EC would not save space", Definite: true}
	}
	s.mu.Lock()
	s.forced[id] = true
	s.mu.Unlock()
	return nil
}

// Run is the scheduling loop; it only acts on the primary.
func (s *Scheduler) Run() {
	nextFlush := time.Now().Add(5 * time.Second)
	for {
		time.Sleep(tick)
		if !s.core.IsPrimary() {
			continue
		}
		if time.Now().After(nextFlush) {
			s.core.FlushReads()
			nextFlush = time.Now().Add(5 * time.Second)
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
		if len(s.busy) >= batch {
			break
		}
		if s.busy[obj.ID] || now.Before(s.retryAt[obj.ID]) {
			continue
		}
		active := !obj.Live || obj.State == state.Encoding || obj.State == state.ECDurable ||
			obj.State == state.Rehydrating || obj.State == state.ReplicasReclaimed && s.isHot(obj)
		cleanup := len(obj.RetiredStripes) != 0 || obj.ReplicaReclaimLSN != 0
		if active || cleanup || s.canEncode(obj, now) {
			s.busy[obj.ID] = true
			out = append(out, obj)
		}
	}
	return out
}

// canEncode must be called under the scheduler mutex.
func (s *Scheduler) canEncode(obj *state.Object, now time.Time) bool {
	if !obj.Live || obj.State != state.Replicated || obj.PendingMove != nil || !s.Enabled() || s.core.MigrationBlock() != nil || !beneficial(obj) {
		return false
	}
	if s.rollbackHeld(obj, now) {
		return false
	}
	if s.forced[obj.ID] {
		return true
	}
	last := time.UnixMilli(obj.CommittedMS)
	if read, ok := s.core.LastAccess(obj.ID); ok && read.After(last) {
		last = read
	}
	return now.Sub(last) >= s.coldAfter
}

func (s *Scheduler) rollbackHeld(obj *state.Object, now time.Time) bool {
	return obj.RollbackMS != 0 && now.Sub(time.UnixMilli(obj.RollbackMS)) < s.rollbackHold
}

func (s *Scheduler) done(obj *state.Object) {
	current, exists := s.core.State.Object(obj.ID)
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.busy, obj.ID)
	if !exists || current.LayoutEpoch != obj.LayoutEpoch {
		delete(s.retryAt, obj.ID)
		if !exists {
			delete(s.forced, obj.ID)
		}
		return
	}
	// A failed target must not monopolize all workers while it is unreachable.
	s.retryAt[obj.ID] = time.Now().Add(time.Second)
}

func beneficial(obj *state.Object) bool {
	var parity uint64
	for i := 0; i < len(obj.Chunks); i += dataCount {
		parity += 3 * obj.Chunks[i].Length
	}
	return obj.Size != 0 && obj.Size+parity < 3*obj.Size
}

func (s *Scheduler) transition(obj *state.Object, change state.LayoutSet) (uint64, error) {
	rec, err := s.core.Mutate(state.RecLayoutSet, func() (any, error) {
		current, ok := s.core.State.Object(obj.ID)
		if !ok || !current.Live || current.LayoutEpoch != obj.LayoutEpoch || current.State != obj.State {
			return nil, fmt.Errorf("layout changed")
		}
		if change.State == state.Encoding && (!s.Enabled() || s.core.MigrationBlock() != nil) {
			return nil, fmt.Errorf("migration blocked")
		}
		return change, nil
	})
	return rec.LSN, err
}

func (s *Scheduler) isHot(obj *state.Object) bool {
	threshold := s.hotReads
	if threshold <= 0 {
		threshold = 30
	}
	return s.core.RecentReads(obj.ID, time.UnixMilli(obj.RollbackMS)) >= threshold
}

func (s *Scheduler) migrate(obj *state.Object) {
	defer s.done(obj)
	release := s.core.Maintain(obj.ID)
	defer release()
	current, exists := s.core.State.Object(obj.ID)
	if !exists || current.LayoutEpoch != obj.LayoutEpoch || current.Live != obj.Live {
		return
	}
	obj = current
	_, epoch, _ := s.core.Role()
	if !obj.Live {
		s.collect(obj, epoch)
		return
	}
	if len(obj.RetiredStripes) != 0 {
		s.reclaimFragments(obj, epoch)
	}
	if obj.State == state.Replicated && obj.ReplicaReclaimLSN != 0 {
		s.reclaimReplicas(obj, epoch)
		obj, exists = s.core.State.Object(obj.ID)
		if !exists || obj.ReplicaReclaimLSN != 0 {
			return
		}
	}
	if s.isHot(obj) {
		change := state.LayoutSet{ObjectID: obj.ID, AtMS: time.Now().UnixMilli(), HoldForRollback: true}
		switch obj.State {
		case state.Encoding, state.ECDurable:
			change.State, change.Stripes = state.Replicated, []state.StripeSet{}
		case state.ReplicasReclaimed:
			change.State = state.Rehydrating
		}
		if change.State != "" {
			s.transition(obj, change)
			return
		}
	}
	if obj.State == state.Rehydrating {
		if err := s.rehydrate(obj, epoch); err != nil {
			log.Printf("rehydrate %d: %v", obj.ID, err)
		}
		return
	}
	if obj.State == state.Replicated {
		s.mu.Lock()
		eligible := s.canEncode(obj, time.Now())
		s.mu.Unlock()
		if !eligible {
			return
		}
		stripes, err := s.plan(obj)
		if err != nil {
			return
		}
		if _, err = s.transition(obj, state.LayoutSet{ObjectID: obj.ID, State: state.Encoding, Stripes: stripes, AtMS: time.Now().UnixMilli()}); err != nil {
			return
		}
		s.mu.Lock()
		delete(s.forced, obj.ID)
		s.mu.Unlock()
		obj, _ = s.core.State.Object(obj.ID)
	}
	if obj == nil {
		return
	}
	// A restarted primary resumes the logged candidate; a different attempt gets a new generation.
	if obj.State == state.Encoding {
		for _, st := range obj.Stripes {
			if err := s.encodeStripe(obj, state.StripeSet{Index: st.Index, Generation: st.Generation, Nodes: st.Nodes}, epoch); err != nil {
				log.Printf("encode %d: %v", obj.ID, err)
				s.transition(obj, state.LayoutSet{ObjectID: obj.ID, State: state.Replicated, Stripes: []state.StripeSet{}, AtMS: time.Now().UnixMilli()})
				return
			}
		}
		if _, err := s.transition(obj, state.LayoutSet{ObjectID: obj.ID, State: state.ECDurable, AtMS: time.Now().UnixMilli()}); err != nil {
			return
		}
		obj, _ = s.core.State.Object(obj.ID)
	}
	if obj == nil {
		return
	}
	if obj.State == state.ECDurable {
		if _, err := s.transition(obj, state.LayoutSet{ObjectID: obj.ID, State: state.ReplicasReclaimed, AtMS: time.Now().UnixMilli()}); err != nil {
			return
		}
		obj, _ = s.core.State.Object(obj.ID)
	}
	if obj == nil || obj.State != state.ReplicasReclaimed || obj.ReplicaReclaimLSN == 0 {
		return
	}
	s.reclaimReplicas(obj, epoch)
}

func (s *Scheduler) reclaimFragments(obj *state.Object, epoch uint64) {
	allDeleted := true
	for _, stripe := range obj.RetiredStripes {
		for pos, node := range stripe.Nodes {
			if node != "" && s.core.Chunks.DeleteFragment(node, obj.ID, stripe.Index, pos, stripe.Generation, epoch) != nil {
				allDeleted = false
			}
		}
	}
	if allDeleted {
		s.transition(obj, state.LayoutSet{ObjectID: obj.ID, State: obj.State, FragmentsReclaimed: true})
	}
}

func (s *Scheduler) reclaimReplicas(obj *state.Object, epoch uint64) {
	allDeleted := true
	for i, nodes := range obj.RetiredReplicas {
		for _, node := range nodes {
			if err := s.core.Chunks.DeleteReplica(node, obj.ID, obj.Chunks[i].Index, epoch, obj.RetiredCycle); err != nil {
				allDeleted = false
			}
		}
	}
	if allDeleted {
		s.transition(obj, state.LayoutSet{ObjectID: obj.ID, State: obj.State, ReclaimComplete: true, AtMS: time.Now().UnixMilli()})
	}
}

func (s *Scheduler) collect(obj *state.Object, epoch uint64) {
	success := true
	for i, chunk := range obj.Chunks {
		// Supersession can race with an incomplete rehydration. A node
		// may occur in two lists, but the intents are not interchangeable.
		remove := func(nodes []string, cycle uint32) {
			for _, node := range nodes {
				if err := s.core.Chunks.DeleteReplica(node, obj.ID, chunk.Index, epoch, cycle); err != nil {
					success = false
				}
			}
		}
		remove(chunk.Replicas, obj.ReplicaCycle)
		if move := obj.PendingMove; move != nil && move.Index == chunk.Index {
			remove([]string{move.Target}, obj.ReplicaCycle)
		}
		if i < len(obj.RestoreReplicas) {
			remove(obj.RestoreReplicas[i], obj.RestoreCycle())
		}
		if i < len(obj.RetiredReplicas) {
			remove(obj.RetiredReplicas[i], obj.RetiredCycle)
		}
	}
	for _, stripe := range append(obj.Stripes, obj.RetiredStripes...) {
		for pos, node := range stripe.Nodes {
			if node != "" && s.core.Chunks.DeleteFragment(node, obj.ID, stripe.Index, pos, stripe.Generation, epoch) != nil {
				success = false
			}
		}
	}
	if success {
		s.core.Mutate(state.RecLayoutSet, func() (any, error) {
			current, ok := s.core.State.Object(obj.ID)
			if !ok || current.Live || current.LayoutEpoch != obj.LayoutEpoch {
				return nil, fmt.Errorf("layout changed")
			}
			return state.LayoutSet{ObjectID: obj.ID, State: state.Gone, AtMS: time.Now().UnixMilli()}, nil
		})
	}
}

func (s *Scheduler) plan(obj *state.Object) ([]state.StripeSet, error) {
	var stripes []state.StripeSet
	for first := 0; first < len(obj.Chunks); first += dataCount {
		cands := placement.FromInventory(s.core.Inv, s.core.NodeUp, s.core.UsedBytes)
		d := min(dataCount, len(obj.Chunks)-first)
		selected, err := placement.Fragments(cands, d+3)
		if err != nil {
			return nil, err
		}
		nodes := make([]string, fragments)
		for i, n := range selected {
			pos := i
			size := obj.Chunks[first].Length
			if i >= d {
				pos = dataCount + i - d
			} else {
				size = obj.Chunks[first+i].Length
			}
			nodes[pos] = n
			s.core.PlanBytes(n, size)
		}
		if obj.LayoutEpoch >= 1<<32 {
			return nil, fmt.Errorf("generation exhausted")
		}
		stripes = append(stripes, state.StripeSet{Index: uint32(first / dataCount), Generation: uint32(obj.LayoutEpoch), Nodes: nodes})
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
			url, err := s.core.Chunks.PeerURL(r)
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
		if node == "" {
			continue
		}
		url, err := s.core.Chunks.PeerURL(node)
		if err != nil {
			return err
		}
		req.Targets = append(req.Targets, chunkclient.EncodeTarget{FragIndex: pos, Node: node, URL: url})
	}
	coordinator := req.Chunks[0].Sources[0].Node
	return s.core.Chunks.Encode(coordinator, req, epoch)
}

func (s *Scheduler) rehydrate(obj *state.Object, epoch uint64) error {
	cycle := obj.RestoreCycle()
	if cycle <= obj.ReplicaCycle {
		return fmt.Errorf("missing or reused replica cycle for object %d", obj.ID)
	}
	replicas := obj.RestoreReplicas
	if len(replicas) == 0 {
		candidates := placement.FromInventory(s.core.Inv, s.core.NodeUp, s.core.UsedBytes)
		replicas = make([][]string, len(obj.Chunks))
		for i, chunk := range obj.Chunks {
			var err error
			replicas[i], err = placement.Replicas(candidates, nil)
			if err != nil {
				return err
			}
			for _, target := range replicas[i] {
				s.core.PlanBytes(target, chunk.Length)
			}
		}
		if _, err := s.transition(obj, state.LayoutSet{ObjectID: obj.ID, State: obj.State, RestoreReplicas: replicas}); err != nil {
			return err
		}
		obj, _ = s.core.State.Object(obj.ID)
	}
	for _, stripe := range obj.Stripes {
		request := chunkclient.RestoreRequest{
			ReplicaCycle: cycle,
			ObjectID: strconv.FormatUint(obj.ID, 10), ObjectSize: strconv.FormatUint(obj.Size, 10),
			Stripe: stripe.Index, Generation: stripe.Generation,
		}
		coordinator := ""
		for pos, node := range stripe.Nodes {
			if node == "" || !s.core.NodeUp(node) {
				continue
			}
			url, err := s.core.Chunks.PeerURL(node)
			if err != nil {
				return err
			}
			request.Sources = append(request.Sources, chunkclient.FragmentSource{Position: pos, URL: url})
			if coordinator == "" {
				coordinator = node
			}
		}
		if coordinator == "" {
			return fmt.Errorf("stripe %d has no reachable coordinator", stripe.Index)
		}
		first := int(stripe.Index) * dataCount
		for i := first; i < first+dataCount && i < len(obj.Chunks); i++ {
			chunk := obj.Chunks[i]
			ch := chunkclient.RestoreChunk{Position: i - first, Length: chunk.Length, CRC32C: chunk.CRC32C}
			for _, target := range replicas[i] {
				url, err := s.core.Chunks.PeerURL(target)
				if err != nil {
					return err
				}
				ch.Targets = append(ch.Targets, url)
			}
			request.Chunks = append(request.Chunks, ch)
		}
		if err := s.core.Chunks.Restore(coordinator, request, epoch); err != nil {
			return err
		}
	}
	_, err := s.transition(obj, state.LayoutSet{ObjectID: obj.ID, State: state.Replicated,
		Replicas: replicas, Stripes: []state.StripeSet{}, AtMS: time.Now().UnixMilli()})
	return err
}
