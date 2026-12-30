// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package cluster holds the per-member runtime shared by the API, replication,
// migration and repair loops.
package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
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

var (
	// ErrNotPrimary means that this member is not the primary and logged nothing.
	ErrNotPrimary = errors.New("not primary")
	// ErrUncertain means that a record was logged but not confirmed before the lease
	// ended. It can still take effect under a later epoch.
	ErrUncertain = errors.New("outcome unknown")
	// ErrUnknownRecord means that the primary sent a record type of a newer version.
	ErrUnknownRecord = errors.New("unknown WAL record type")
)

// StandbyState is what the witness records about the other metadata member.
type StandbyState int

const (
	StandbyUnknown   StandbyState = iota // an update of the record has no confirmed outcome
	StandbyInSync                        // it may take over at any time
	StandbyOutOfSync                     // it cannot take over
)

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
	Inv           *config.Inventory
	Self          config.Node
	State         *state.State
	Log           *wal.Log
	Chunks        *chunkclient.Client
	Metrics       *metrics.Registry
	Started       time.Time
	AtRisk        atomic.Uint64
	PendingRepair atomic.Uint64

	// Hooks of the replication manager. AwaitReplication returns once the log up to an LSN
	// survives the loss of this member. ReserveEC returns once only members that understand
	// EC state can take over.
	AwaitReplication func(lsn uint64) error
	ReserveEC        func() error

	writeMu     sync.Mutex // held from building a record until it is confirmed
	maintenance [256]sync.Mutex

	mu           sync.RWMutex
	role         string
	epoch        uint64
	primaryID    string
	leaseUntil   time.Time
	settling     bool // promoted, but the inherited log is not confirmed yet
	ready        bool
	standby      StandbyState
	members      map[string]*Member
	memberNoted  chan struct{} // closed and replaced by NoteMember
	heartbeats   map[string]heartbeat
	planned      map[string]uint64
	access       map[uint64][]time.Time
	pendingReads state.AccessBatch
}

// New builds the runtime for one member.
func New(inv *config.Inventory, self config.Node, st *state.State, log *wal.Log) *Core {
	core := &Core{Inv: inv, Self: self, State: st, Log: log, Chunks: chunkclient.New(inv), Metrics: metrics.New(),
		Started: time.Now(), role: "candidate", members: map[string]*Member{}, memberNoted: make(chan struct{}),
		heartbeats: map[string]heartbeat{}, planned: map[string]uint64{}, access: map[uint64][]time.Time{},
		pendingReads: state.AccessBatch{}}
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
	switch {
	case c.role != "primary":
		return c.role, c.epoch, c.primaryID
	case !time.Now().Before(c.leaseUntil):
		return "standby", c.epoch, ""
	case c.settling:
		return "candidate", c.epoch, ""
	}
	return c.role, c.epoch, c.primaryID
}

// HoldsLease reports whether this member may ship its log. Unlike IsPrimary it is already
// true while a new primary confirms the log it took over.
func (c *Core) HoldsLease() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.role == "primary" && time.Now().Before(c.leaseUntil)
}

// Ready reports whether this member has found its place in the cluster since it started.
func (c *Core) Ready() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.ready
}

// Follow makes this member a standby; epochs never move backwards.
func (c *Core) Follow(epoch uint64, primary string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.role, c.primaryID, c.ready = "standby", primary, true
	c.leaseUntil, c.settling = time.Time{}, false
	c.epoch = max(c.epoch, epoch)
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

// Promote records the granted epoch and makes this member primary. The log it inherited can
// end with records that only this member has, so they are confirmed before it serves them.
func (c *Core) Promote(epoch uint64, until time.Time) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if !time.Now().Before(until) {
		return ErrNotPrimary
	}
	if _, err := c.Log.Append(state.RecEpoch, state.Epoch{Epoch: epoch, Holder: c.Self.ID}); err != nil {
		return err
	}
	c.settle()
	if !c.SetLease(epoch, until) {
		c.Follow(epoch, "")
		return ErrNotPrimary
	}
	if err := c.confirm(); err != nil {
		c.Follow(epoch, "")
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.settling, c.ready = false, true
	return nil
}

// settle keeps this member from acting as primary until Promote has confirmed the log. What
// the standby reported in an earlier term does not count for that.
func (c *Core) settle() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.settling = true
	for _, m := range c.members {
		m.AppliedLSN = 0
	}
}

// IsPrimary reports whether this member currently accepts mutations.
func (c *Core) IsPrimary() bool {
	role, _, _ := c.Role()
	return role == "primary"
}

// Mutate builds a record under the write lock, logs it and applies it once it is confirmed.
// The state therefore never shows a change that a later primary could lack. Nothing was
// logged after ErrNotPrimary or an error of build; any other error leaves the outcome open.
func (c *Core) Mutate(typ uint32, build func() (any, error)) (wal.Record, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if !c.IsPrimary() {
		return wal.Record{}, ErrNotPrimary
	}
	if err := c.confirm(); err != nil {
		return wal.Record{}, err
	}
	body, err := build()
	change, layout := body.(state.LayoutSet)
	if err == nil && layout && change.State == state.Encoding && c.ReserveEC != nil {
		err = c.ReserveEC()
	}
	// Even a refusal counts only if it was decided on the state of the current primary: this
	// process may have been suspended and replaced in the meantime.
	if !c.IsPrimary() {
		return wal.Record{}, ErrNotPrimary
	}
	if err != nil {
		return wal.Record{}, err
	}
	previous, exists := c.State.Object(change.ObjectID)
	rec, err := c.Log.Append(typ, body)
	if err != nil {
		return wal.Record{}, err
	}
	if err := c.confirm(); err != nil {
		return rec, fmt.Errorf("%w: %v", ErrUncertain, err)
	}
	if layout && exists && change.State != "" && change.State != state.Gone && previous.State != change.State {
		c.Metrics.Add("tidewater_migration_transitions_total", "Committed state transitions",
			metrics.Labels("from", previous.State, "to", change.State), 1)
	}
	return rec, nil
}

// confirm waits until every logged record survives the loss of this member, then applies
// the ones the state does not show yet. The caller holds writeMu.
func (c *Core) confirm() error {
	last := c.Log.LastLSN()
	if c.State.Applied() == last {
		return nil
	}
	if c.AwaitReplication != nil {
		if err := c.AwaitReplication(last); err != nil {
			return err
		}
	}
	return c.applyLogged()
}

func (c *Core) applyLogged() error {
	for last := c.Log.LastLSN(); c.State.Applied() < last; {
		for _, rec := range c.Log.From(c.State.Applied(), 0) {
			if err := c.State.Apply(rec); err != nil {
				return err
			}
		}
	}
	return nil
}

// Maintain serializes storage changes to one object across migration, repair and sweep.
func (c *Core) Maintain(id uint64) func() {
	mutex := &c.maintenance[id%uint64(len(c.maintenance))]
	mutex.Lock()
	return mutex.Unlock
}

// TryMaintain is Maintain for a caller that can come back later.
func (c *Core) TryMaintain(id uint64) (release func(), ok bool) {
	mutex := &c.maintenance[id%uint64(len(c.maintenance))]
	return mutex.Unlock, mutex.TryLock()
}

// WithStableWAL runs check on the primary while everything in its log is confirmed and
// nothing can be added.
func (c *Core) WithStableWAL(check func(last uint64)) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.IsPrimary() && c.confirm() == nil {
		check(c.Log.LastLSN())
	}
}

// Replicate follows a primary: it stores and applies the records received from it. It stops
// in front of a record this version does not know.
func (c *Core) Replicate(epoch uint64, primary string, records []wal.Record) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.HoldsLease() {
		return errors.New("cannot replicate another log while holding the lease")
	}
	if _, known, _ := c.Role(); epoch < known {
		return fmt.Errorf("records of epoch %d arrived after epoch %d", epoch, known)
	}
	known := records
	for i, rec := range records {
		if !state.Known(rec.Type) {
			known = records[:i]
			break
		}
	}
	if err := c.Log.AppendReplicated(known...); err != nil {
		return err
	}
	if err := c.applyLogged(); err != nil {
		return err
	}
	c.Follow(epoch, primary)
	if len(known) < len(records) {
		return fmt.Errorf("%w %d", ErrUnknownRecord, records[len(known)].Type)
	}
	return nil
}

// ReconcileStandby drops the records after prefix, where this log differs from the
// primary's.
func (c *Core) ReconcileStandby(prefix uint64) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.HoldsLease() {
		return errors.New("cannot drop records while holding the lease")
	}
	if err := c.Log.Trim(prefix); err != nil {
		return err
	}
	return c.State.Reset(c.Log)
}

// SetStandby publishes what the witness records about the other member.
func (c *Core) SetStandby(standby StandbyState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.standby = standby
}

// Standby returns what the witness records about the other member.
func (c *Core) Standby() StandbyState {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.standby
}

// NoteMember records the handshake headers of a replication request.
func (c *Core) NoteMember(id, version string, features []string, applied uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.members[id] = &Member{ID: id, SoftwareVersion: version, Features: features, AppliedLSN: applied, LastSeen: time.Now()}
	close(c.memberNoted)
	c.memberNoted = make(chan struct{})
}

// MemberNoted returns a channel that is closed by the next NoteMember.
func (c *Core) MemberNoted() <-chan struct{} {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.memberNoted
}

// Member returns what is known about one member; it is empty before the first request.
func (c *Core) Member(id string) Member {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if m, ok := c.members[id]; ok {
		return *m
	}
	return Member{ID: id}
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

// Touch records a read access of an object. FlushReads replicates it later.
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
	_, err := c.Mutate(state.RecAccessBatch, func() (any, error) { return pending, nil })
	if err == nil || errors.Is(err, ErrUncertain) {
		return // a logged batch takes effect together with the log
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, times := range pending {
		c.pendingReads[id] = append(times, c.pendingReads[id]...)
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

// SupportsEC reports whether a member with these features may see migration records.
func SupportsEC(features []string) bool {
	return slices.Contains(features, "ec-rs63-v1")
}

// MigrationBlock returns the reason why no object may enter ENCODING, or nil.
func (c *Core) MigrationBlock() any {
	for _, m := range c.Members() {
		if !SupportsEC(m.Features) {
			return "standby_incompatible"
		}
	}
	return nil
}
