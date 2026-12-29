// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package state is the metadata state machine rebuilt from the WAL.
package state

import (
	"encoding/json"
	"fmt"
	"sort"
	"sync"

	"tidewater/meta/internal/wal"
)

// ChunkSize is fixed for the lifetime of a cluster.
const ChunkSize uint64 = 4 << 20

// Object layout states. The prototype only ever writes REPLICATED, ENCODING and
// REPLICAS_RECLAIMED; the remaining names are reserved for the finished migration.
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
}

func (o *Object) clone() *Object {
	c := *o
	c.Chunks = make([]Chunk, len(o.Chunks))
	for i, ch := range o.Chunks {
		ch.Replicas = append([]string(nil), ch.Replicas...)
		c.Chunks[i] = ch
	}
	c.Stripes = make([]Stripe, len(o.Stripes))
	for i, st := range o.Stripes {
		st.Nodes = append([]string(nil), st.Nodes...)
		c.Stripes[i] = st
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
	tokens     map[string]uint64
	delTokens  map[string]Delete
	nodes      map[string]string
	epoch      uint64
	holder     string
	nextObject uint64
	nextUpload uint64
	applied    uint64
}

// New returns an empty state.
func New() *State {
	return &State{
		keys:       map[string]KeyEntry{},
		objects:    map[uint64]*Object{},
		uploads:    map[uint64]*Upload{},
		tokens:     map[string]uint64{},
		delTokens:  map[string]Delete{},
		nodes:      map[string]string{},
		nextObject: FirstObjectID,
		nextUpload: 1,
	}
}

// Apply folds one WAL record into the state. Records at or below the applied LSN are ignored.
func (s *State) Apply(rec wal.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec.LSN <= s.applied {
		return nil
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
			s.applyLayout(b)
		}
	case RecEpoch:
		var b Epoch
		if err = json.Unmarshal(rec.Body, &b); err == nil && b.Epoch > s.epoch {
			s.epoch, s.holder = b.Epoch, b.Holder
		}
	default:
		// Records written by newer primaries are skipped so that a standby keeps
		// replicating during a rolling upgrade instead of stopping at the first
		// record type it does not know.
	}
	if err != nil {
		return fmt.Errorf("apply lsn %d type %d: %w", rec.LSN, rec.Type, err)
	}
	s.applied = rec.LSN
	return nil
}

func (s *State) applyUploadBegin(b UploadBegin) {
	s.uploads[b.UploadID] = &Upload{ID: b.UploadID, ObjectID: b.ObjectID, Key: b.Key, Size: b.Size, Token: b.Token, Plan: b.Chunks}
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
	up.Committed, up.Version = true, b.Version
	s.retire(up.Key)
	s.keys[up.Key] = KeyEntry{Version: b.Version, ObjectID: obj.ID}
	return nil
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

func (s *State) applyLayout(b LayoutSet) {
	obj := s.objects[b.ObjectID]
	if obj == nil {
		return
	}
	if b.State == Gone {
		delete(s.objects, b.ObjectID)
		return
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

func copyUpload(up *Upload) Upload {
	c := *up
	c.Plan = append([]ChunkPlan(nil), up.Plan...)
	return c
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
