// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package cluster holds the per-member runtime shared by the API, replication,
// migration and repair loops.
package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"tidewater/meta/internal/chunkclient"
	"tidewater/meta/internal/config"
	"tidewater/meta/internal/metrics"
	"tidewater/meta/internal/state"
	"tidewater/meta/internal/wal"
)

// SoftwareVersion and Features are advertised to the other metadata member.
const SoftwareVersion = "1.5.0"

// Features lists the protocol features of this build.
var Features = []string{"wal-v2", "ec-rs63-v1"}

// ErrNotPrimary is returned by Mutate on a standby.
var ErrNotPrimary = errors.New("not primary")

// Member is what the primary knows about another metadata member.
type Member struct {
	ID              string
	SoftwareVersion string
	Features        []string
	AppliedLSN      uint64
	LastSeen        time.Time
}

type heartbeat struct {
	at   time.Time
	used uint64
}

// Core is shared by every subsystem of one metadata member.
type Core struct {
	Inv              *config.Inventory
	Self             config.Node
	State            *state.State
	Log              *wal.Log
	Chunks           *chunkclient.Client
	Metrics          *metrics.Registry
	Started          time.Time
	AtRisk           atomic.Uint64
	PendingRepair    atomic.Uint64
	AwaitReplication func(uint64) error

	writeMu     sync.Mutex
	maintenance [256]sync.Mutex

	mu           sync.RWMutex
	role         string
	epoch        uint64
	primaryID    string
	leaseUntil   time.Time
	members      map[string]*Member
	heartbeats   map[string]heartbeat
	planned      map[string]uint64
	access       map[uint64][]time.Time
	pendingReads state.AccessBatch
}

// New builds the runtime for one member.
func New(inv *config.Inventory, self config.Node, st *state.State, log *wal.Log) *Core {
	core := &Core{Inv: inv, Self: self, State: st, Log: log, Chunks: chunkclient.New(inv), Metrics: metrics.New(),
		Started: time.Now(), role: "candidate", members: map[string]*Member{}, heartbeats: map[string]heartbeat{},
		planned: map[string]uint64{}, access: map[uint64][]time.Time{}, pendingReads: state.AccessBatch{}}
	core.Chunks.MutationDeadline = func(epoch uint64) time.Time {
		core.mu.RLock()
		defer core.mu.RUnlock()
		if core.role == "primary" && core.epoch == epoch {
			return core.leaseUntil
		}
		return time.Time{}
	}
	return core
}

// Role returns this member's role, the highest epoch it knows and the primary's id.
func (c *Core) Role() (string, uint64, string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.role == "primary" && !time.Now().Before(c.leaseUntil) {
		return "standby", c.epoch, ""
	}
	return c.role, c.epoch, c.primaryID
}

// SetRole updates the role; epochs never move backwards.
func (c *Core) SetRole(role string, epoch uint64, primary string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.role, c.primaryID = role, primary
	c.leaseUntil = time.Time{}
	if epoch > c.epoch {
		c.epoch = epoch
	}
}

// SetLease publishes a grant whose deadline was measured from the request start.
func (c *Core) SetLease(epoch uint64, until time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if epoch < c.epoch || !time.Now().Before(until) {
		return false
	}
	c.role, c.epoch, c.primaryID = "primary", epoch, c.Self.ID
	c.leaseUntil = until
	return true
}

// Promote persists the granted epoch before making this member writable.
func (c *Core) Promote(epoch uint64, until time.Time) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if !time.Now().Before(until) {
		return ErrNotPrimary
	}
	record, err := c.Log.Append(state.RecEpoch, state.Epoch{Epoch: epoch, Holder: c.Self.ID})
	if err != nil {
		return err
	}
	if err := c.State.Apply(record); err != nil {
		return err
	}
	if !c.SetLease(epoch, until) {
		return ErrNotPrimary
	}
	return nil
}

// IsPrimary reports whether this member currently accepts mutations.
func (c *Core) IsPrimary() bool {
	role, _, _ := c.Role()
	return role == "primary"
}

// Mutate builds a record under the write lock, appends it to the local WAL and applies it.
// The standby picks the record up on its next poll.
func (c *Core) Mutate(typ uint32, build func() (any, error)) (wal.Record, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if !c.IsPrimary() {
		return wal.Record{}, ErrNotPrimary
	}
	body, err := build()
	if err != nil {
		return wal.Record{}, err
	}
	if !c.IsPrimary() {
		return wal.Record{}, ErrNotPrimary
	}
	rec, err := c.Log.Append(typ, body)
	if err != nil {
		return wal.Record{}, err
	}
	if c.AwaitReplication != nil {
		if err := c.AwaitReplication(rec.LSN); err != nil {
			return rec, err
		}
	}
	if change, ok := body.(state.LayoutSet); ok {
		obj, exists := c.State.Object(change.ObjectID)
		if err := c.State.Apply(rec); err != nil {
			return rec, err
		}
		if exists && change.State != "" && change.State != state.Gone && obj.State != change.State {
			c.Metrics.Add("tidewater_migration_transitions_total", "Committed state transitions",
				metrics.Labels("from", obj.State, "to", change.State), 1)
		}
		return rec, nil
	}
	return rec, c.State.Apply(rec)
}

// Maintain serializes storage changes to one object across migration and repair.
func (c *Core) Maintain(id uint64) func() {
	mutex := &c.maintenance[id%uint64(len(c.maintenance))]
	mutex.Lock()
	return mutex.Unlock
}

// WithStableWAL checks replication progress without racing a new local append.
func (c *Core) WithStableWAL(check func(uint64)) {
	if c.writeMu.TryLock() {
		defer c.writeMu.Unlock()
		if c.IsPrimary() {
			check(c.Log.LastLSN())
		}
	}
}

// ReconcileStandby discards only a suffix whose prefix differs from the active primary.
func (c *Core) ReconcileStandby(prefix uint64) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.IsPrimary() {
		return fmt.Errorf("cannot reconcile WAL while primary")
	}
	if err := c.Log.Trim(prefix); err != nil {
		return err
	}
	return c.State.Reset(c.Log)
}

// NoteMember records the handshake headers of a replication request.
func (c *Core) NoteMember(id, version string, features []string, applied uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.members[id] = &Member{ID: id, SoftwareVersion: version, Features: features, AppliedLSN: applied, LastSeen: time.Now()}
}

// Members returns the known members ordered by id.
func (c *Core) Members() []Member {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]Member, 0, len(c.members))
	for _, m := range c.members {
		out = append(out, *m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// NoteHeartbeat records a chunk server heartbeat.
func (c *Core) NoteHeartbeat(node string, used uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.heartbeats[node] = heartbeat{at: time.Now(), used: used}
	delete(c.planned, node)
}

// NodeUp reports whether a chunk node sent a heartbeat in the last 10 s. Nodes are
// assumed up during the first 15 s after this member starts.
func (c *Core) NodeUp(node string) bool {
	c.mu.RLock()
	hb, ok := c.heartbeats[node]
	c.mu.RUnlock()
	if !ok {
		return time.Since(c.Started) < 15*time.Second
	}
	return time.Since(hb.at) < 10*time.Second
}

// HeartbeatAge is the time since a chunk role last reported.
func (c *Core) HeartbeatAge(node string) time.Duration {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if hb, ok := c.heartbeats[node]; ok {
		return time.Since(hb.at)
	}
	return time.Since(c.Started)
}

// NodeLost classifies a prolonged single-node outage independently of a rack outage.
func (c *Core) NodeLost(id string) bool {
	if c.NodeUp(id) || c.HeartbeatAge(id) < c.Inv.Duration("repair_delay_s", 5*time.Minute) {
		return false
	}
	node, ok := c.Inv.Node(id)
	if !ok {
		return false
	}
	for _, peer := range c.Inv.ByRole("chunk") {
		if peer.ID != id && peer.Rack == node.Rack && c.NodeUp(peer.ID) {
			return true
		}
	}
	return false
}

// UsedBytes is the last reported usage plus placements made since that report.
func (c *Core) UsedBytes(node string) uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.heartbeats[node].used + c.planned[node]
}

// PlanBytes accounts for data placed on a node before its next heartbeat.
func (c *Core) PlanBytes(node string, n uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.planned[node] += n
}

// Touch records a read access of an object. Access times are kept in memory only;
// they are a scheduling hint, not metadata.
func (c *Core) Touch(objectID uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	recent := c.access[objectID]
	first := 0
	for first < len(recent) && now.Sub(recent[first]) > time.Minute {
		first++
	}
	c.access[objectID] = append(recent[first:], now)
	c.pendingReads[objectID] = append(c.pendingReads[objectID], now.UnixNano())
}

// FlushReads logs recently observed reads in one replication round.
func (c *Core) FlushReads() {
	c.mu.Lock()
	pending := c.pendingReads
	c.pendingReads = state.AccessBatch{}
	c.mu.Unlock()
	if len(pending) == 0 {
		return
	}
	if _, err := c.Mutate(state.RecAccessBatch, func() (any, error) { return pending, nil }); err != nil {
		c.mu.Lock()
		for id, times := range pending {
			c.pendingReads[id] = append(times, c.pendingReads[id]...)
		}
		c.mu.Unlock()
	}
}

// LastAccess reports the newest replicated or locally observed read.
func (c *Core) LastAccess(objectID uint64) (time.Time, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	last, _ := c.State.ReadAccesses(objectID, 0)
	times := c.access[objectID]
	if len(times) != 0 && times[len(times)-1].UnixNano() > last {
		return times[len(times)-1], true
	}
	return time.Unix(0, last), last != 0
}

// RecentReads counts accesses since both the window cutoff and the last rollback.
func (c *Core) RecentReads(id uint64, after time.Time) int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	cutoff := time.Now().Add(-time.Minute)
	if after.After(cutoff) {
		cutoff = after
	}
	last, n := c.State.ReadAccesses(id, cutoff.UnixNano())
	for i := len(c.access[id]) - 1; i >= 0; i-- {
		read := c.access[id][i]
		if !read.After(cutoff) || read.UnixNano() <= last {
			break
		}
		n++
	}
	return n
}

// PrimaryURL returns the URL of the member this one believes is primary.
func (c *Core) PrimaryURL() string {
	_, _, p := c.Role()
	if n, ok := c.Inv.Node(p); ok {
		return n.URL
	}
	return ""
}

// MemberByURL maps a service URL back to a metadata member id.
func (c *Core) MemberByURL(url string) string {
	for _, n := range c.Inv.ByRole("meta") {
		if n.URL == url {
			return n.ID
		}
	}
	return ""
}

// APIError is an error with the wire representation of meta-api.md.
type APIError struct {
	Status    int
	Code      string
	Message   string
	Retryable bool
	Definite  bool
	Extra     map[string]any
}

func (e *APIError) Error() string { return e.Code + ": " + e.Message }

// WriteJSON writes a JSON body with the given status.
func WriteJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// WriteError writes an APIError body.
func WriteError(w http.ResponseWriter, e *APIError) {
	body := map[string]any{"code": e.Code, "message": e.Message, "retryable": e.Retryable, "definite": e.Definite}
	for k, v := range e.Extra {
		body[k] = v
	}
	WriteJSON(w, e.Status, body)
}

// WriteNotPrimary replies NOT_PRIMARY with a hint when the primary is known.
func (c *Core) WriteNotPrimary(w http.ResponseWriter) {
	if u := c.PrimaryURL(); u != "" && u != c.Self.URL {
		w.Header().Set("x-tide-primary", u)
	}
	WriteError(w, &APIError{Status: http.StatusServiceUnavailable, Code: "NOT_PRIMARY", Message: "this member is not the primary", Retryable: true, Definite: true})
}

func SupportsEC(features []string) bool {
	for _, f := range features {
		if f == "ec-rs63-v1" {
			return true
		}
	}
	return false
}

func (c *Core) MigrationBlock() any {
	for _, m := range c.Members() {
		if !SupportsEC(m.Features) {
			return "standby_incompatible"
		}
	}
	return nil
}
