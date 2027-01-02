// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package migrate drives crash-recoverable transitions between replicated and EC layouts.
package migrate

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strconv"
	"sync"
	"time"

	"tidewater/meta/internal/chunkclient"
	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/placement"
	"tidewater/meta/internal/state"
)

const (
	tick       = 250 * time.Millisecond
	retryDelay = time.Second // an unreachable node must not occupy the workers
	batch      = 4
	dataCount  = 6
	fragments  = 9
)

var (
	errChanged = errors.New("object changed") // decide again from its new state
	errPending = errors.New("containers are left on unreachable nodes")
)

// Scheduler picks cold objects and drives their encoding.
type Scheduler struct {
	core         *cluster.Core
	coldAfter    time.Duration
	rollbackHold time.Duration
	encodeStall  time.Duration
	hotReads     int64
	mu           sync.Mutex
	forced       map[uint64]bool
	busy         map[uint64]bool
	retryAt      map[uint64]time.Time
}

// New reads the policy settings from the inventory.
func New(core *cluster.Core) *Scheduler {
	return &Scheduler{
		core:         core,
		coldAfter:    core.Inv.Duration("cold_after_s", 7*24*time.Hour),
		rollbackHold: core.Inv.Duration("rollback_hold_s", 30*time.Minute),
		encodeStall:  core.Inv.Duration("encode_stall_s", 15*time.Minute),
		hotReads:     max(1, core.Inv.Int("hot_reads_per_60s", 30)),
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

func widestStripe(obj *state.Object) int {
	return min(dataCount, len(obj.Chunks)) + 3
}

// BlockedReason reports a cluster-wide block only if no beneficial replicated
// object can be placed. With no such objects, consider the smallest possible
// beneficial stripe (two data fragments and three parity fragments).
func BlockedReason(core *cluster.Core) any {
	if reason := core.MigrationBlock(); reason != nil {
		return reason
	}
	candidates := placement.FromInventory(core.Inv, core.NodeUp, core.UsedBytes)
	if _, err := placement.Fragments(candidates, dataCount+3); err == nil {
		return nil
	}
	width := 0
	for _, obj := range core.State.Objects() {
		if obj.Live && obj.State == state.Replicated && beneficial(obj) && (width == 0 || widestStripe(obj) < width) {
			width = widestStripe(obj)
		}
	}
	if width == 0 {
		width = 5
	}
	if _, err := placement.Fragments(candidates, width); err != nil {
		return "placement_unavailable"
	}
	return nil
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
	// The first stripe is the widest. Check it without reserving space or
	// rejecting shorter stripes that still fit during a rack outage.
	candidates := placement.FromInventory(s.core.Inv, s.core.NodeUp, s.core.UsedBytes)
	if _, err := placement.Fragments(candidates, widestStripe(obj)); err != nil {
		return &cluster.APIError{Status: 409, Code: "MIGRATION_BLOCKED", Message: "placement_unavailable", Definite: true}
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
		for _, id := range s.pick() {
			go func() { s.finish(id, s.migrate(id)) }()
		}
	}
}

// pick reserves the objects that have something to do. A forced request does not wait until
// a worker is free.
func (s *Scheduler) pick() []uint64 {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []uint64
	for _, obj := range s.core.State.Objects() {
		if len(s.busy) >= batch && !s.forced[obj.ID] || s.busy[obj.ID] || now.Before(s.retryAt[obj.ID]) {
			continue
		}
		active := !obj.Live || obj.State == state.Encoding || obj.State == state.ECDurable ||
			obj.State == state.Rehydrating || obj.State == state.ReplicasReclaimed && s.isHot(obj)
		cleanup := len(obj.RetiredStripes) != 0 || obj.ReplicaReclaimLSN != 0
		if active || cleanup || s.canEncode(obj, now) {
			s.busy[obj.ID] = true
			out = append(out, obj.ID)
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
		delete(s.forced, obj.ID) // the rollback is the more recent request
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

// finish releases an object that pick reserved.
func (s *Scheduler) finish(id uint64, err error) {
	obj, exists := s.core.State.Object(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.busy, id)
	delete(s.retryAt, id)
	if exists && err != nil {
		s.retryAt[id] = time.Now().Add(retryDelay)
	}
	if !exists || !obj.Live {
		delete(s.forced, id)
	}
}

func beneficial(obj *state.Object) bool {
	var parity uint64
	for i := 0; i < len(obj.Chunks); i += dataCount {
		parity += 3 * obj.Chunks[i].Length
	}
	return obj.Size != 0 && obj.Size+parity < 3*obj.Size
}

func (s *Scheduler) isHot(obj *state.Object) bool {
	return int64(s.core.RecentReads(obj.ID, time.UnixMilli(obj.RollbackMS))) >= s.hotReads
}

// transition logs a change that was derived from obj, unless the object changed meanwhile.
func (s *Scheduler) transition(obj *state.Object, change state.LayoutSet) error {
	change.ObjectID, change.AtMS = obj.ID, time.Now().UnixMilli()
	_, err := s.core.Mutate(state.RecLayoutSet, func() (any, error) {
		current, ok := s.core.State.Object(obj.ID)
		if !ok || current.Live != obj.Live || current.LayoutEpoch != obj.LayoutEpoch || current.State != obj.State {
			return nil, errChanged
		}
		if change.State == state.Encoding && (!s.Enabled() || s.core.MigrationBlock() != nil) {
			return nil, fmt.Errorf("migration blocked")
		}
		return change, nil
	})
	return err
}

// migrate advances one object until its state asks for nothing more. Every step starts from
// the logged state, so a new primary continues where the previous one stopped.
func (s *Scheduler) migrate(id uint64) error {
	defer s.core.Maintain(id)()
	pending := s.reclaimFragments(id)
	for {
		obj, exists := s.core.State.Object(id)
		if !exists {
			return nil
		}
		_, epoch, _ := s.core.Role()
		change, err := s.next(obj, epoch)
		if change != nil {
			err = errors.Join(err, s.transition(obj, *change))
		}
		switch {
		case errors.Is(err, errChanged):
		case err != nil:
			return err
		case change == nil:
			return pending
		}
	}
}

// next does the work that the state of obj asks for and returns the transition that the
// work justifies, or nil if the object stays as it is. A failed encoding returns both the
// transition that aborts it and the error.
func (s *Scheduler) next(obj *state.Object, epoch uint64) (*state.LayoutSet, error) {
	if !obj.Live {
		if !s.collect(obj, epoch) {
			return nil, errPending
		}
		return &state.LayoutSet{State: state.Gone}, nil
	}
	hot := s.isHot(obj)
	switch obj.State {
	case state.Encoding:
		if hot {
			return &state.LayoutSet{State: state.Replicated, Stripes: []state.StripeSet{}, HoldForRollback: true}, nil
		}
		switch err := s.encode(obj, epoch); {
		case errors.Is(err, errChanged):
			return nil, err
		case err != nil:
			log.Printf("encode %d: %v", obj.ID, err)
			return &state.LayoutSet{State: state.Replicated, Stripes: []state.StripeSet{}}, err
		}
		return &state.LayoutSet{State: state.ECDurable}, nil
	case state.ECDurable:
		s.mu.Lock()
		delete(s.forced, obj.ID)
		s.mu.Unlock()
		if hot {
			return &state.LayoutSet{State: state.Replicated, Stripes: []state.StripeSet{}, HoldForRollback: true}, nil
		}
		return &state.LayoutSet{State: state.ReplicasReclaimed}, nil
	case state.Rehydrating:
		change, err := s.rehydrate(obj, epoch)
		if err != nil {
			log.Printf("rehydrate %d: %v", obj.ID, err)
		}
		return change, err
	case state.ReplicasReclaimed:
		if hot {
			return &state.LayoutSet{State: state.Rehydrating}, nil
		}
	}
	if obj.ReplicaReclaimLSN != 0 {
		// A further encoding would retire another cycle, so it waits for this one.
		if !s.reclaimReplicas(obj, epoch) {
			return nil, errPending
		}
		return &state.LayoutSet{State: obj.State, ReclaimComplete: true}, nil
	}
	s.mu.Lock()
	eligible := s.canEncode(obj, time.Now())
	s.mu.Unlock()
	if !eligible {
		return nil, nil
	}
	stripes, err := s.plan(obj)
	if err != nil {
		return nil, err
	}
	return &state.LayoutSet{State: state.Encoding, Stripes: stripes}, nil
}

// reclaimFragments deletes what an aborted, cancelled or rolled back attempt left behind. A
// node that is down delays only this cleanup, not the next steps of the object.
func (s *Scheduler) reclaimFragments(id uint64) error {
	obj, exists := s.core.State.Object(id)
	if !exists || !obj.Live || len(obj.RetiredStripes) == 0 {
		return nil
	}
	_, epoch, _ := s.core.Role()
	if !s.removeFragments(obj.ID, obj.RetiredStripes, epoch) {
		return errPending
	}
	return s.transition(obj, state.LayoutSet{State: obj.State, FragmentsReclaimed: true})
}

func (s *Scheduler) reclaimReplicas(obj *state.Object, epoch uint64) bool {
	removed := true
	for i, nodes := range obj.RetiredReplicas {
		removed = s.removeReplicas(obj.ID, obj.Chunks[i].Index, nodes, obj.RetiredCycle, epoch) && removed
	}
	return removed
}

// collect deletes all containers of an object that is no longer live.
func (s *Scheduler) collect(obj *state.Object, epoch uint64) bool {
	removed := s.reclaimReplicas(obj, epoch)
	for i, chunk := range obj.Chunks {
		// Supersession can race with an incomplete rehydration. A node may occur in two
		// lists, but the intents are not interchangeable.
		removed = s.removeReplicas(obj.ID, chunk.Index, chunk.Replicas, obj.ReplicaCycle, epoch) && removed
		if move := obj.PendingMove; move != nil && move.Index == chunk.Index {
			removed = s.removeReplicas(obj.ID, chunk.Index, []string{move.Target}, obj.ReplicaCycle, epoch) && removed
		}
		if i < len(obj.RestoreReplicas) {
			removed = s.removeReplicas(obj.ID, chunk.Index, obj.RestoreReplicas[i], obj.RestoreCycle(), epoch) && removed
		}
	}
	return s.removeFragments(obj.ID, append(obj.Stripes, obj.RetiredStripes...), epoch) && removed
}

func (s *Scheduler) removeReplicas(id uint64, index uint32, nodes []string, cycle uint32, epoch uint64) bool {
	removed := true
	for _, node := range nodes {
		removed = s.remove(node, func() error {
			return s.core.Chunks.DeleteReplica(node, id, index, epoch, cycle)
		}) && removed
	}
	return removed
}

func (s *Scheduler) removeFragments(id uint64, stripes []state.Stripe, epoch uint64) bool {
	removed := true
	for _, stripe := range stripes {
		for pos, node := range stripe.Nodes {
			if node == "" {
				continue
			}
			removed = s.remove(node, func() error {
				return s.core.Chunks.DeleteFragment(node, id, stripe.Index, pos, stripe.Generation, epoch)
			}) && removed
		}
	}
	return removed
}

// remove runs one deletion and reports whether the container is gone. A node that is down
// is asked again later. The containers of a lost node count as gone: should it return, the
// sweep deletes them.
func (s *Scheduler) remove(node string, request func() error) bool {
	if s.core.NodeLost(node) {
		return true
	}
	return s.core.NodeUp(node) && request() == nil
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

// encode writes the fragments of the logged attempt. A new primary resumes an attempt that
// it finds; only a further attempt gets a new generation. It stops early when the object was
// deleted or rolled back, or became hot.
func (s *Scheduler) encode(obj *state.Object, epoch uint64) error {
	ctx, cancel := context.WithDeadline(context.Background(), time.UnixMilli(obj.EncodingMS).Add(s.encodeStall))
	defer cancel()
	for _, stripe := range obj.Stripes {
		if s.core.State.LayoutEpoch(obj.ID) != obj.LayoutEpoch || s.isHot(obj) {
			return errChanged
		}
		if err := s.encodeStripe(ctx, obj, stripe, epoch); err != nil {
			return err
		}
	}
	return nil
}

func (s *Scheduler) encodeStripe(ctx context.Context, obj *state.Object, stripe state.Stripe, epoch uint64) error {
	first := int(stripe.Index) * dataCount
	chunks := obj.Chunks[first:min(first+dataCount, len(obj.Chunks))]
	req := chunkclient.EncodeRequest{
		ObjectID:   strconv.FormatUint(obj.ID, 10),
		ObjectSize: strconv.FormatUint(obj.Size, 10),
		Stripe:     stripe.Index,
		Generation: stripe.Generation,
	}
	// The coordinator is a node that already stores as many of the chunks as possible.
	coordinator, held := "", map[string]int{}
	for _, chunk := range chunks {
		source := chunkclient.EncodeChunk{Index: chunk.Index, Length: chunk.Length, CRC32C: chunk.CRC32C}
		for _, node := range chunk.Replicas {
			url, err := s.core.Chunks.PeerURL(node)
			if err != nil {
				return err
			}
			if !s.core.NodeUp(node) {
				continue
			}
			source.Sources = append(source.Sources, chunkclient.Source{Node: node, URL: url})
			held[node]++
			if held[node] > held[coordinator] {
				coordinator = node
			}
		}
		if len(source.Sources) == 0 {
			return fmt.Errorf("chunk %d has no reachable replica", chunk.Index)
		}
		req.Chunks = append(req.Chunks, source)
	}
	for pos, node := range stripe.Nodes {
		if node == "" {
			continue
		}
		url, err := s.core.Chunks.PeerURL(node)
		if err != nil {
			return err
		}
		req.Targets = append(req.Targets, chunkclient.EncodeTarget{FragIndex: pos, Node: node, URL: url})
	}
	return s.core.Chunks.Encode(ctx, coordinator, req, epoch)
}

// rehydrate restores three replicas of every chunk at the logged targets. It first replaces
// targets that went down: a copy is only ever written to a location that is logged.
func (s *Scheduler) rehydrate(obj *state.Object, epoch uint64) (*state.LayoutSet, error) {
	cycle := obj.RestoreCycle()
	if cycle <= obj.ReplicaCycle {
		return nil, fmt.Errorf("missing or reused replica cycle %d", cycle)
	}
	targets, changed, err := s.restoreTargets(obj)
	if err != nil {
		return nil, err
	}
	if changed {
		return &state.LayoutSet{State: obj.State, RestoreReplicas: targets}, nil
	}
	for _, stripe := range obj.Stripes {
		if err := s.restoreStripe(obj, stripe, cycle, epoch); err != nil {
			return nil, err
		}
	}
	return &state.LayoutSet{State: state.Replicated, Replicas: obj.RestoreReplicas, Stripes: []state.StripeSet{}}, nil
}

func (s *Scheduler) restoreTargets(obj *state.Object) (targets [][]string, changed bool, err error) {
	for i, chunk := range obj.Chunks {
		var logged []string
		if i < len(obj.RestoreReplicas) {
			logged = obj.RestoreReplicas[i]
		}
		nodes, err := placement.Complete(placement.FromInventory(s.core.Inv, s.core.NodeUp, s.core.UsedBytes), logged)
		if err != nil {
			return nil, false, err
		}
		for _, node := range nodes {
			if !slices.Contains(logged, node) {
				changed = true
				s.core.PlanBytes(node, chunk.Length)
			}
		}
		targets = append(targets, nodes)
	}
	return targets, changed, nil
}

func (s *Scheduler) restoreStripe(obj *state.Object, stripe state.Stripe, cycle uint32, epoch uint64) error {
	request := chunkclient.RestoreRequest{
		ReplicaCycle: cycle,
		ObjectID:     strconv.FormatUint(obj.ID, 10), ObjectSize: strconv.FormatUint(obj.Size, 10),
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
		restored := chunkclient.RestoreChunk{Position: i - first, Length: chunk.Length, CRC32C: chunk.CRC32C}
		for _, target := range obj.RestoreReplicas[i] {
			url, err := s.core.Chunks.PeerURL(target)
			if err != nil {
				return err
			}
			restored.Targets = append(restored.Targets, url)
		}
		request.Chunks = append(request.Chunks, restored)
	}
	return s.core.Chunks.Restore(coordinator, request, epoch)
}
