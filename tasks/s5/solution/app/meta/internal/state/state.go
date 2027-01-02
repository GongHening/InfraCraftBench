// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package state is the metadata state machine rebuilt from the WAL.
package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"tidewater/meta/internal/wal"
)

// ChunkSize is fixed for the lifetime of a cluster.
const ChunkSize uint64 = 4 << 20

// Object layout states (meta-api.md section 5.1). Gone never becomes visible: it drops an
// object whose containers have been deleted.
const (
	Replicated        = "REPLICATED"
	Encoding          = "ENCODING"
	ECDurable         = "EC_DURABLE"
	ReplicasReclaimed = "REPLICAS_RECLAIMED"
	Rehydrating       = "REHYDRATING"
	Gone              = "GONE"
)

// FirstObjectID: identifiers are allocated from the upper half of the u64 space so
// they never collide with the 1.2-era identifiers imported from the previous store.
const FirstObjectID uint64 = 1<<63 + 1

// Chunk is one 4 MiB slice of an object and the nodes holding its replicas.
type Chunk struct {
	Index    uint32
	Length   uint64
	CRC32C   string
	Replicas []string
}

// Stripe is an erasure-coded group of six chunks.
type Stripe struct {
	Index      uint32
	Generation uint32
	Nodes      []string
}

// Object is an immutable committed blob.
type Object struct {
	ID          uint64
	Key         string
	Version     uint64
	Size        uint64
	State       string
	Chunks      []Chunk
	Stripes     []Stripe
	LayoutEpoch uint64
	Live        bool
	CommittedMS int64
	EncodingMS  int64 // start of the current ENCODING attempt
	RollbackMS  int64 // end of the last rollback
	// The copy made by a client upload starts at cycle zero. A completed
	// rehydration adopts the committed generation of stripe zero. Cleanup
	// can still be outstanding for a different cycle of this same object.
	ReplicaCycle      uint32
	RetiredCycle      uint32
	ReplicaReclaimLSN uint64
	RetiredReplicas   [][]string
	RetiredStripes    []Stripe
	RestoreReplicas   [][]string
	PendingMove       *ReplicaMove
}

// RestoreCycle is derived from the replicated EC plan, never from a
// process-local counter or the primary epoch. Call before dropping the plan.
func (o *Object) RestoreCycle() uint32 {
	for _, stripe := range o.Stripes {
		if stripe.Index == 0 {
			return stripe.Generation
		}
	}
	return 0
}

// HasReplica reports whether the layout names a replica container: a current or planned
// copy, or one whose deletion is still being driven by the scheduler.
func (o *Object) HasReplica(node string, index, cycle uint32) bool {
	i := int(index)
	if i >= len(o.Chunks) {
		return false
	}
	if cycle == o.ReplicaCycle {
		if slices.Contains(o.Chunks[i].Replicas, node) {
			return true
		}
		if move := o.PendingMove; move != nil && move.Index == index && move.Target == node {
			return true
		}
	}
	return i < len(o.RestoreReplicas) && cycle == o.RestoreCycle() && slices.Contains(o.RestoreReplicas[i], node) ||
		i < len(o.RetiredReplicas) && cycle == o.RetiredCycle && slices.Contains(o.RetiredReplicas[i], node)
}

// HasFragment is HasReplica for a fragment container.
func (o *Object) HasFragment(node string, stripe, generation, position uint32) bool {
	for _, list := range [][]Stripe{o.Stripes, o.RetiredStripes} {
		for _, st := range list {
			if st.Index == stripe && st.Generation == generation && int(position) < len(st.Nodes) && st.Nodes[position] == node {
				return true
			}
		}
	}
	return false
}

func (o *Object) clone() *Object {
	c := *o
	if o.PendingMove != nil {
		move := *o.PendingMove
		c.PendingMove = &move
	}
	c.Chunks = make([]Chunk, len(o.Chunks))
	for i, ch := range o.Chunks {
		ch.Replicas = append([]string(nil), ch.Replicas...)
		c.Chunks[i] = ch
	}
	if o.RetiredReplicas != nil {
		c.RetiredReplicas = make([][]string, len(o.RetiredReplicas))
		for i, nodes := range o.RetiredReplicas {
			c.RetiredReplicas[i] = append([]string(nil), nodes...)
		}
	}
	c.Stripes = make([]Stripe, len(o.Stripes))
	for i, st := range o.Stripes {
		st.Nodes = append([]string(nil), st.Nodes...)
		c.Stripes[i] = st
	}
	c.RetiredStripes = append([]Stripe(nil), o.RetiredStripes...)
	c.RestoreReplicas = make([][]string, len(o.RestoreReplicas))
	for i, nodes := range o.RestoreReplicas {
		c.RestoreReplicas[i] = append([]string(nil), nodes...)
	}
	return &c
}

// Upload is a reserved object id that becomes an object at commit.
type Upload struct {
	ID        uint64
	ObjectID  uint64
	Key       string
	Size      uint64
	Token     string
	Plan      []ChunkPlan
	BegunMS   int64
	Committed bool
	Version   uint64
}

// KeyEntry is the current version of a key.
type KeyEntry struct {
	Version  uint64
	ObjectID uint64
	Deleted  bool
}

// State holds everything a primary needs to answer clients.
type State struct {
	mu         sync.RWMutex
	keys       map[string]KeyEntry
	objects    map[uint64]*Object
	uploads    map[uint64]*Upload
	open       map[uint64]uint64 // object id reserved by an uncommitted upload -> upload id
	tokens     map[string]uint64
	delTokens  map[string]Delete
	nodes      map[string]string
	epoch      uint64
	holder     string
	nextObject uint64
	nextUpload uint64
	applied    uint64
	migration  string
	migrated   uint64
	access     AccessBatch
	risk       RiskEpisode
}

func (s *State) Risk() RiskEpisode {
	s.mu.RLock()
	defer s.mu.RUnlock()
	risk := s.risk
	risk.Nodes = slices.Clone(risk.Nodes)
	return risk
}

// New returns an empty state.
func New() *State {
	return &State{
		keys:       map[string]KeyEntry{},
		objects:    map[uint64]*Object{},
		uploads:    map[uint64]*Upload{},
		open:       map[uint64]uint64{},
		tokens:     map[string]uint64{},
		delTokens:  map[string]Delete{},
		nodes:      map[string]string{},
		nextObject: FirstObjectID,
		nextUpload: 1,
		migration:  "paused",
		access:     AccessBatch{},
	}
}

// Reset reconstructs a standby's state after discarding a divergent suffix.
func (s *State) Reset(log *wal.Log) error {
	next := New()
	if err := log.Replay(next.Apply); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys, s.objects, s.uploads, s.open = next.keys, next.objects, next.uploads, next.open
	s.tokens, s.delTokens, s.nodes = next.tokens, next.delTokens, next.nodes
	s.epoch, s.holder, s.applied = next.epoch, next.holder, next.applied
	s.nextObject, s.nextUpload = next.nextObject, next.nextUpload
	s.migration, s.migrated, s.access = next.migration, next.migrated, next.access
	s.risk = next.risk
	return nil
}

// Apply folds one WAL record into the state. Records at or below the applied LSN are
// ignored; a gap or a record that cannot be applied is an error, never skipped.
func (s *State) Apply(rec wal.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec.LSN <= s.applied {
		return nil
	}
	if rec.LSN != s.applied+1 {
		return fmt.Errorf("apply lsn %d after %d", rec.LSN, s.applied)
	}
	var err error
	switch rec.Type {
	case RecUploadBegin:
		var b UploadBegin
		if err = json.Unmarshal(rec.Body, &b); err == nil {
			s.applyUploadBegin(b)
		}
	case RecCommit:
		var b Commit
		if err = json.Unmarshal(rec.Body, &b); err == nil {
			err = s.applyCommit(b)
		}
	case RecDelete:
		var b Delete
		if err = json.Unmarshal(rec.Body, &b); err == nil {
			s.applyDelete(b)
		}
	case RecNodeState:
		var b NodeState
		if err = json.Unmarshal(rec.Body, &b); err == nil {
			s.nodes[b.Node] = b.State
		}
	case RecLayoutSet:
		var b LayoutSet
		if err = json.Unmarshal(rec.Body, &b); err == nil {
			s.applyLayout(b, rec.LSN)
		}
	case RecMigration:
		var setting string
		if err = json.Unmarshal(rec.Body, &setting); err == nil {
			if setting != "paused" && setting != "running" {
				err = fmt.Errorf("unknown migration setting %q", setting)
			} else {
				s.migration = setting
			}
		}
	case RecAccessBatch:
		var batch AccessBatch
		if err = json.Unmarshal(rec.Body, &batch); err == nil {
			for id, incoming := range batch {
				if len(incoming) == 0 || s.objects[id] == nil || !s.objects[id].Live {
					continue
				}
				previous := s.access[id]
				cutoff := incoming[len(incoming)-1] - int64(time.Minute)
				i := sort.Search(len(previous), func(i int) bool { return previous[i] > cutoff })
				previous = previous[i:]
				if len(previous) != 0 {
					last := previous[len(previous)-1]
					j := sort.Search(len(incoming), func(j int) bool { return incoming[j] > last })
					incoming = incoming[j:]
				}
				s.access[id] = append(previous, incoming...)
			}
		}
	case RecEpoch:
		var b Epoch
		if err = json.Unmarshal(rec.Body, &b); err == nil && b.Epoch > s.epoch {
			s.epoch, s.holder = b.Epoch, b.Holder
		}
	case RecUploadExpire:
		var b UploadExpire
		if err = json.Unmarshal(rec.Body, &b); err == nil {
			s.applyUploadExpire(b.UploadID)
		}
	case RecRiskEpisode:
		var b RiskEpisode
		if err = json.Unmarshal(rec.Body, &b); err == nil {
			s.risk = b
		}
	case RecChunkStored:
		var b ChunkStored
		if err = json.Unmarshal(rec.Body, &b); err == nil {
			up := s.uploads[b.UploadID]
			if up == nil || up.Committed || up.ObjectID != b.ObjectID || int(b.Index) >= len(up.Plan) {
				err = fmt.Errorf("invalid stored chunk for upload %d", b.UploadID)
			} else {
				up.Plan[b.Index].StoredCRC = b.CRC32C
			}
		}
	default:
		err = errors.New("unknown record type")
	}
	if err != nil {
		return fmt.Errorf("apply lsn %d type %d: %w", rec.LSN, rec.Type, err)
	}
	s.applied = rec.LSN
	return nil
}

func (s *State) applyUploadBegin(b UploadBegin) {
	s.uploads[b.UploadID] = &Upload{ID: b.UploadID, ObjectID: b.ObjectID, Key: b.Key, Size: b.Size, Token: b.Token,
		Plan: b.Chunks, BegunMS: b.AtMS}
	s.open[b.ObjectID] = b.UploadID
	s.tokens[b.Token] = b.UploadID
	if b.UploadID >= s.nextUpload {
		s.nextUpload = b.UploadID + 1
	}
	if b.ObjectID >= s.nextObject {
		s.nextObject = b.ObjectID + 1
	}
}

func (s *State) applyCommit(b Commit) error {
	up, ok := s.uploads[b.UploadID]
	if !ok {
		return fmt.Errorf("commit of unknown upload %d", b.UploadID)
	}
	if up.Committed {
		return nil
	}
	sums := map[uint32]string{}
	for _, c := range b.Chunks {
		sums[c.Index] = c.CRC32C
	}
	obj := &Object{ID: up.ObjectID, Key: up.Key, Version: b.Version, Size: up.Size, State: Replicated,
		LayoutEpoch: 1, Live: true, CommittedMS: b.AtMS}
	for _, p := range up.Plan {
		obj.Chunks = append(obj.Chunks, Chunk{Index: p.Index, Length: p.Length, CRC32C: sums[p.Index],
			Replicas: append([]string(nil), p.Replicas...)})
	}
	s.objects[obj.ID] = obj
	delete(s.open, obj.ID)
	up.Committed, up.Version = true, b.Version
	s.retire(up.Key)
	s.keys[up.Key] = KeyEntry{Version: b.Version, ObjectID: obj.ID}
	return nil
}

func (s *State) applyUploadExpire(id uint64) {
	up := s.uploads[id]
	if up == nil || up.Committed {
		return
	}
	delete(s.uploads, id)
	delete(s.open, up.ObjectID)
	if s.tokens[up.Token] == id {
		delete(s.tokens, up.Token)
	}
}

func (s *State) applyDelete(b Delete) {
	s.retire(b.Key)
	s.keys[b.Key] = KeyEntry{Version: b.Version, Deleted: true}
	if b.Token != "" {
		s.delTokens[b.Token] = b
	}
}

// retire marks the key's current object as no longer live.
func (s *State) retire(key string) {
	prev, ok := s.keys[key]
	if !ok || prev.Deleted {
		return
	}
	if old := s.objects[prev.ObjectID]; old != nil {
		old.Live = false
		old.LayoutEpoch++
	}
}

func (s *State) applyLayout(b LayoutSet, lsn uint64) {
	obj := s.objects[b.ObjectID]
	if obj == nil {
		return
	}
	if b.State == Gone {
		delete(s.objects, b.ObjectID)
		delete(s.access, b.ObjectID)
		return
	}
	if b.PendingMove != nil {
		obj.PendingMove = b.PendingMove
		obj.LayoutEpoch++
		return
	}
	if b.FinishMove {
		move := obj.PendingMove
		if move == nil {
			return
		}
		// Publication and the cycle-specific cleanup intent are atomic.
		// The existing reclaim worker can replay this even after a failover.
		chunk := &obj.Chunks[move.Index]
		obj.RetiredCycle = obj.ReplicaCycle
		obj.ReplicaReclaimLSN = lsn
		obj.RetiredReplicas = make([][]string, len(obj.Chunks))
		obj.RetiredReplicas[move.Index] = []string{chunk.Replicas[move.Position]}
		chunk.Replicas[move.Position] = move.Target
		obj.PendingMove = nil
		obj.LayoutEpoch++
		return
	}
	if b.ReclaimComplete {
		obj.ReplicaReclaimLSN = 0
		obj.RetiredCycle = 0
		obj.RetiredReplicas = nil
		return
	}
	if b.FragmentsReclaimed {
		obj.RetiredStripes = nil
		return
	}
	if b.RestoreReplicas != nil {
		obj.RestoreReplicas = b.RestoreReplicas
		obj.LayoutEpoch++
		return
	}
	if b.State == Replicated && obj.State != Replicated {
		obj.RetiredStripes = append(obj.RetiredStripes, obj.Stripes...)
		if b.HoldForRollback || obj.State == Rehydrating {
			obj.RollbackMS = b.AtMS
		}
		if obj.State == Rehydrating {
			obj.ReplicaCycle = obj.RestoreCycle()
			for i, retired := range obj.RetiredReplicas {
				if i < len(b.Replicas) {
					obj.RetiredReplicas[i] = slices.DeleteFunc(retired, func(node string) bool {
						return slices.Contains(b.Replicas[i], node)
					})
				}
			}
			obj.RestoreReplicas = nil
		}
	}
	if b.State == ReplicasReclaimed && obj.State != ReplicasReclaimed {
		if obj.State == ECDurable {
			obj.ReplicaReclaimLSN = lsn
			obj.RetiredCycle = obj.ReplicaCycle
			obj.RetiredReplicas = make([][]string, len(obj.Chunks))
			for i := range obj.Chunks {
				obj.RetiredReplicas[i] = obj.Chunks[i].Replicas
				obj.Chunks[i].Replicas = nil
			}
		}
		s.migrated += obj.Size
	}
	if b.State == Encoding && obj.State != Encoding {
		obj.EncodingMS = b.AtMS
	}
	obj.State = b.State
	if b.Stripes != nil {
		obj.Stripes = nil
		for _, st := range b.Stripes {
			obj.Stripes = append(obj.Stripes, Stripe{Index: st.Index, Generation: st.Generation, Nodes: append([]string(nil), st.Nodes...)})
		}
	}
	if b.Replicas != nil {
		for i := range obj.Chunks {
			if i < len(b.Replicas) {
				obj.Chunks[i].Replicas = append([]string(nil), b.Replicas[i]...)
			}
		}
	}
	obj.LayoutEpoch++
}

// Applied is the highest LSN folded into the state.
func (s *State) Applied() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.applied
}

// Epoch returns the latest recorded primary epoch and its holder.
func (s *State) Epoch() (uint64, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.epoch, s.holder
}

// NextIDs returns the identifiers the next upload would receive.
func (s *State) NextIDs() (uint64, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nextUpload, s.nextObject
}

// UploadByToken finds an upload by its client token.
func (s *State) UploadByToken(token string) (Upload, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	id, ok := s.tokens[token]
	if !ok {
		return Upload{}, false
	}
	return copyUpload(s.uploads[id]), true
}

// Upload returns a copy of an upload.
func (s *State) Upload(id uint64) (Upload, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	up, ok := s.uploads[id]
	if !ok {
		return Upload{}, false
	}
	return copyUpload(up), true
}

// StaleUploads lists the uncommitted uploads begun at or before the cutoff.
func (s *State) StaleUploads(cutoffMS int64) []uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []uint64
	for _, id := range s.open {
		if s.uploads[id].BegunMS <= cutoffMS {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

// Forgotten reports whether an object id was allocated once and nothing refers to it any
// more: its upload expired or its object was collected.
func (s *State) Forgotten(id uint64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, open := s.open[id]
	return id >= FirstObjectID && id < s.nextObject && !open && s.objects[id] == nil
}

// ErasureCoded reports whether any object has, or may still have, fragments.
func (s *State) ErasureCoded() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, obj := range s.objects {
		if obj.State != Replicated || len(obj.RetiredStripes) != 0 {
			return true
		}
	}
	return false
}

func copyUpload(up *Upload) Upload {
	c := *up
	c.Plan = append([]ChunkPlan(nil), up.Plan...)
	return c
}

// Current returns the object a key names, or nil if it names none, and the version of the
// key. Both belong to the same moment.
func (s *State) Current(key string) (*Object, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	entry := s.keys[key]
	obj := s.objects[entry.ObjectID]
	if entry.Deleted || obj == nil {
		return nil, entry.Version
	}
	return obj.clone(), entry.Version
}

// Key returns the current entry of a key.
func (s *State) Key(key string) (KeyEntry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.keys[key]
	return e, ok
}

// DeleteByToken returns the tombstone written for a request token, if any.
func (s *State) DeleteByToken(token string) (Delete, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	d, ok := s.delTokens[token]
	return d, ok
}

// Object returns a copy of an object.
func (s *State) Object(id uint64) (*Object, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	obj, ok := s.objects[id]
	if !ok {
		return nil, false
	}
	return obj.clone(), true
}

// LayoutEpoch returns the layout epoch of an object, or 0 if it does not exist.
func (s *State) LayoutEpoch(id uint64) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if obj := s.objects[id]; obj != nil {
		return obj.LayoutEpoch
	}
	return 0
}

// Objects returns copies of every known object ordered by id.
func (s *State) Objects() []*Object {
	s.mu.RLock()
	out := make([]*Object, 0, len(s.objects))
	for _, obj := range s.objects {
		out = append(out, obj.clone())
	}
	s.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// NodeState returns the last recorded liveness decision for a node ("" if none).
func (s *State) NodeState(node string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nodes[node]
}

// Migration reports the persisted setting and lifetime migrated logical bytes.
func (s *State) Migration() (string, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.migration, s.migrated
}

func (s *State) ReadAccesses(id uint64, cutoff int64) (latest int64, count int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	times := s.access[id]
	if len(times) != 0 {
		latest = times[len(times)-1]
		count = len(times) - sort.Search(len(times), func(i int) bool { return times[i] > cutoff })
	}
	return latest, count
}
