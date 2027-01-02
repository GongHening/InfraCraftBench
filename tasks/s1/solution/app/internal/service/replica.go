// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"infracraftbench.local/harborstone/internal/device"
	"infracraftbench.local/harborstone/internal/store"
)

// replica is a data node. It keeps rows kv/... and obj/... with records, session/... with
// receipts, and meta/fence with the fence of the newest gateway that it has seen.
type replica struct {
	*Server
	db        *store.DB
	device    *device.Monitor
	placement []Route

	admission sync.RWMutex // held for reading by every request of a gateway
	fence     uint64

	keys   names // one lock per record, held while it changes
	recent headers

	lane         lane  // repair traffic in both directions
	repairs      names // admits one repair at a time
	backendReads atomic.Uint64
}

const fenceKey = "meta/fence"

// A fenced absence lives outside the v0 record namespace. A v0 record
// always has a positive version and a missing key has no receipt.
const absentPrefix = "meta/absent/"

func newReplica(s *Server) (*replica, error) {
	r := &replica{Server: s, placement: s.routes()}
	err := os.MkdirAll(s.Self.DataDir, 0o700)
	if err != nil {
		return nil, err
	}
	if r.device, err = device.Open(s.Self.DataDir); err != nil {
		return nil, err
	}
	if r.db, err = store.Open(s.Self.DataDir); err != nil {
		return nil, err
	}
	if err = load(r.db, fenceKey, &r.fence); err != nil {
		return nil, err
	}
	s.run(r.device.Probe)
	return r, nil
}

func (r *replica) ready() bool { return true }

func (r *replica) close() {
	r.device.Close()
	r.db.Close()
}

func (r *replica) handle(mux *http.ServeMux) {
	mux.HandleFunc("/internal/device", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, r.device.Snapshot())
	})
	mux.HandleFunc("/internal/fence", r.promise)
	mux.HandleFunc("/internal/get", r.get)
	mux.HandleFunc("/internal/lookup", r.lookup)
	mux.HandleFunc("/internal/receipt", r.receipt)
	mux.HandleFunc("/internal/replicate", r.replicate)
	mux.HandleFunc("/internal/repair/apply", r.apply)
	mux.HandleFunc("/internal/repair/fetch", r.fetch)
	mux.HandleFunc("/internal/repair/list", r.list)
	mux.HandleFunc("/admin/v1/repair", r.repair)
}

// load decodes the row of a key. A missing row leaves the value as it is.
func load(db *store.DB, key string, value any) error {
	raw, err := db.Get(key)
	if errors.Is(err, store.ErrMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, value)
}

// row encodes a value for storage.
func row(key string, value any) store.Row {
	raw, _ := json.Marshal(value)
	return store.Row{Key: key, Value: raw}
}

// enter admits a request of the gateway that owns the fence, until leave is called. A node that
// has seen a newer gateway refuses all older ones. The first request with a higher fence waits
// for the requests of the older gateway, so that none of their writes can appear later.
func (r *replica) enter(fence uint64) (leave func(), err error) {
	for {
		r.admission.RLock()
		if fence == r.fence {
			return r.admission.RUnlock, nil
		}
		newest := r.fence
		r.admission.RUnlock()
		if fence < newest {
			return nil, errReplaced
		}
		if err := r.raise(fence); err != nil && err != errReplaced {
			return nil, err
		}
	}
}

// raise accepts a gateway that is newer than all others.
func (r *replica) raise(fence uint64) error {
	r.admission.Lock()
	defer r.admission.Unlock()
	if fence <= r.fence {
		return errReplaced
	}
	if err := r.db.Write(row(fenceKey, fence)); err != nil {
		return err
	}
	r.fence = fence
	return nil
}

// query is what a gateway asks about a row.
type query struct {
	Key   string `json:"key,omitempty"`
	Fence uint64 `json:"fence"`
}

// promised is the answer of a data node to a gateway that takes over.
type promised struct {
	Fence    uint64 `json:"fence"`
	Receipts bool   `json:"receipts"` // whether the node holds any receipt
}

// promise tells a new gateway which fence is in use, and accepts its own. A fence of 0 only looks
// around. No fence is accepted twice, so that two gateways cannot start with the same one.
func (r *replica) promise(w http.ResponseWriter, req *http.Request) {
	var q query
	if !decode(w, req, &q) {
		return
	}
	if q.Fence > 0 {
		if err := r.raise(q.Fence); err != nil {
			refuse(w, err)
			return
		}
	}
	r.admission.RLock()
	defer r.admission.RUnlock()
	receipts, err := r.db.Page("session/", "", 1)
	if err != nil {
		refuse(w, err)
		return
	}
	reply(w, http.StatusOK, promised{Fence: r.fence, Receipts: len(receipts) > 0})
}

// get returns a record on behalf of a client that reads it.
func (r *replica) get(w http.ResponseWriter, req *http.Request) {
	r.backendReads.Add(1)
	r.answer(w, req, func(key string) ([]byte, error) {
		raw, err := r.db.Get(key)
		if errors.Is(err, store.ErrMissing) {
			// Check the record and its absence marker under the same lock.
			return r.readCurrent(req.Context(), key)
		}
		return raw, err
	})
}

// lookup returns the record that a mutation is about to replace. The write that follows needs its
// header again.
func (r *replica) lookup(w http.ResponseWriter, req *http.Request) {
	r.answer(w, req, func(key string) ([]byte, error) {
		return r.readCurrent(req.Context(), key)
	})
}

func (r *replica) readCurrent(ctx context.Context, key string) ([]byte, error) {
	unlock, err := r.keys.lock(ctx, key)
	if err != nil {
		return nil, err
	}
	defer unlock()
	raw, _, err := r.current(key)
	return raw, err
}

func (r *replica) receipt(w http.ResponseWriter, req *http.Request) {
	r.answer(w, req, r.db.Get)
}

// answer serves one row to the current gateway. A missing row is an empty object.
func (r *replica) answer(w http.ResponseWriter, req *http.Request, read func(key string) ([]byte, error)) {
	var q query
	if !decode(w, req, &q) {
		return
	}
	leave, err := r.enter(q.Fence)
	if err != nil {
		refuse(w, err)
		return
	}
	defer leave()
	raw, err := read(q.Key)
	if errors.Is(err, store.ErrMissing) {
		raw, err = []byte("{}"), nil
	}
	if err != nil {
		refuse(w, err)
		return
	}
	replyRaw(w, http.StatusOK, raw)
}

// current reads a record and remembers its header. The caller holds the lock of the key.
func (r *replica) current(key string) ([]byte, Header, error) {
	var h Header
	raw, err := r.db.Get(key)
	if errors.Is(err, store.ErrMissing) {
		raw, err = r.db.Get(absentPrefix + key)
	}
	if err == nil {
		err = json.Unmarshal(raw, &h)
	}
	if err == nil || errors.Is(err, store.ErrMissing) {
		r.recent.put(key, h)
	}
	return raw, h, err
}

// header returns the header of the local record, which is empty if there is none. The caller holds
// the lock of the key.
func (r *replica) header(key string) (Header, error) {
	if h, ok := r.recent.get(key); ok {
		return h, nil
	}
	_, h, err := r.current(key)
	if errors.Is(err, store.ErrMissing) {
		err = nil
	}
	return h, err
}

// replicate stores a record for the gateway that has just written it.
func (r *replica) replicate(w http.ResponseWriter, req *http.Request) {
	raw, err := readAll(req.Body, req.ContentLength)
	if err != nil {
		refuse(w, err)
		return
	}
	var h Header
	if err := json.Unmarshal(raw, &h); err != nil {
		refuse(w, err)
		return
	}
	leave, err := r.enter(h.Fence)
	if err != nil {
		refuse(w, err)
		return
	}
	defer leave()
	if err := r.install(req.Context(), h, raw); err != nil {
		refuse(w, err)
		return
	}
	reply(w, http.StatusOK, struct{}{})
}

// install stores a copy of a record together with its receipt, whoever wrote it and however late
// it arrives. An older copy never replaces a newer one. It still brings its receipt if its
// version is part of the local history, and is ignored if the version went to another mutation.
func (r *replica) install(ctx context.Context, h Header, raw []byte) error {
	if h.Key == "" || !r.assigned(h.Key, r.Self.ID) || h.Version == 0 && (h.Fence == 0 || h.SessionKey != "") {
		return fmt.Errorf("record %q does not belong here", h.Key)
	}
	unlock, err := r.keys.lock(ctx, h.Key)
	if err != nil {
		return err
	}
	defer unlock()
	have, err := r.header(h.Key)
	if err != nil {
		return err
	}
	var rows []store.Row
	if h.SessionKey != "" {
		rows = append(rows, row(h.SessionKey, h.receipt()))
	}
	order := h.compare(have)
	switch {
	case order == 0 && h.Digest != have.Digest:
		return fmt.Errorf("two records of %s with version %d", h.Key, h.Version)
	case order == 0:
		return nil
	case order < 0:
		if len(rows) == 0 || !have.includes(h.receipt()) {
			return nil
		}
		return r.db.Write(rows...)
	}
	if h.Version == 0 {
		rows = append(rows, store.Row{Key: h.Key}, store.Row{Key: absentPrefix + h.Key, Value: raw})
	} else {
		rows = append(rows, store.Row{Key: h.Key, Value: raw})
		if have.Version == 0 && have.Fence > 0 {
			rows = append(rows, store.Row{Key: absentPrefix + h.Key})
		}
	}
	if have.SessionKey != "" && have.SessionKey != h.SessionKey && !h.includes(have.receipt()) {
		rows = append(rows, store.Row{Key: have.SessionKey})
	}
	r.recent.drop(h.Key) // until the outcome of the write is known
	if err := r.db.Write(rows...); err != nil {
		return err
	}
	r.recent.put(h.Key, h)
	return nil
}

// assigned reports whether a data node is a replica of a key.
func (r *replica) assigned(key, node string) bool {
	return slices.Contains(r.placement[shard(key)].Replicas, node)
}

// headers remembers the headers of records in recent use, so that a write need not read the
// record that it replaces. It is a cache: changes go to the storage first.
type headers struct {
	mu   sync.Mutex
	rows map[string]Header
}

const recentHeaders = 4096

func (c *headers) get(key string) (Header, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	h, ok := c.rows[key]
	return h, ok
}

func (c *headers) put(key string, h Header) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.rows == nil {
		c.rows = map[string]Header{}
	}
	if len(c.rows) >= recentHeaders {
		for victim := range c.rows {
			delete(c.rows, victim)
			break
		}
	}
	c.rows[key] = h
}

func (c *headers) drop(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.rows, key)
}

func (r *replica) metrics() string {
	var out strings.Builder
	node := r.Self.ID
	fmt.Fprintf(&out, "s1_backend_reads_total{node=%q} %d\n", node, r.backendReads.Load())
	fmt.Fprintf(&out, "s1_repair_bytes_total{node=%q,direction=\"sent\"} %d\n", node, r.lane.sent.Load())
	fmt.Fprintf(&out, "s1_repair_bytes_total{node=%q,direction=\"received\"} %d\n", node, r.lane.received.Load())
	edges := []string{"0.001", "0.005", "0.01", "0.05", "0.1", "0.5", "1", "5"}
	for i, sample := range r.device.Snapshot() {
		labels := fmt.Sprintf("node=%q,device=%q,op=%q", node, r.Self.Device, operations[i])
		for j, edge := range edges {
			fmt.Fprintf(&out, "s1_disk_latency_seconds_bucket{%s,le=%q} %d\n", labels, edge, sample.Buckets[j])
		}
		fmt.Fprintf(&out, "s1_disk_latency_seconds_bucket{%s,le=\"+Inf\"} %d\n", labels, sample.Count)
		fmt.Fprintf(&out, "s1_disk_latency_seconds_count{%s} %d\n", labels, sample.Count)
		fmt.Fprintf(&out, "s1_disk_latency_seconds_sum{%s} %.9f\n", labels, float64(sample.NS)/1e9)
	}
	return out.String()
}
