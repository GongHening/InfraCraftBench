// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package cluster holds the per-member runtime shared by the API, replication,
// migration and repair loops.
package cluster

import (
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"sync"
	"time"

	"tidewater/meta/internal/chunkclient"
	"tidewater/meta/internal/config"
	"tidewater/meta/internal/metrics"
	"tidewater/meta/internal/state"
	"tidewater/meta/internal/wal"
)

// SoftwareVersion and Features are advertised to the other metadata member.
const SoftwareVersion = "1.4.2"

// Features lists the protocol features of this build.
var Features = []string{"wal-v2"}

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
	Inv     *config.Inventory
	Self    config.Node
	State   *state.State
	Log     *wal.Log
	Chunks  *chunkclient.Client
	Metrics *metrics.Registry
	Started time.Time

	writeMu sync.Mutex

	mu         sync.RWMutex
	role       string
	epoch      uint64
	primaryID  string
	members    map[string]*Member
	heartbeats map[string]heartbeat
	planned    map[string]uint64
	access     map[uint64]time.Time
}

// New builds the runtime for one member.
func New(inv *config.Inventory, self config.Node, st *state.State, log *wal.Log) *Core {
	return &Core{Inv: inv, Self: self, State: st, Log: log, Chunks: chunkclient.New(inv), Metrics: metrics.New(),
		Started: time.Now(), role: "candidate", members: map[string]*Member{}, heartbeats: map[string]heartbeat{},
		planned: map[string]uint64{}, access: map[uint64]time.Time{}}
}

// Role returns this member's role, the highest epoch it knows and the primary's id.
func (c *Core) Role() (string, uint64, string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.role, c.epoch, c.primaryID
}

// SetRole updates the role; epochs never move backwards.
func (c *Core) SetRole(role string, epoch uint64, primary string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.role, c.primaryID = role, primary
	if epoch > c.epoch {
		c.epoch = epoch
	}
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
	rec, err := c.Log.Append(typ, body)
	if err != nil {
		return wal.Record{}, err
	}
	return rec, c.State.Apply(rec)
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
	c.access[objectID] = time.Now()
}

// LastAccess returns the last read access seen by this member.
func (c *Core) LastAccess(objectID uint64) (time.Time, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.access[objectID]
	return t, ok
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
