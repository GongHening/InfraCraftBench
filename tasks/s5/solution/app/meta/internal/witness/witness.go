// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package witness implements the lease service that arbitrates the metadata primary.
package witness

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

// featureEC is required to hold the lease while EC state exists.
const featureEC = "ec-rs63-v1"

// Lease is the durable witness record. OutOfSync names a member that may not take over
// because it misses acknowledged records. ECState is set while objects have fragments.
type Lease struct {
	Holder    string `json:"holder"`
	Epoch     uint64 `json:"epoch,string"`
	Expires   int64  `json:"expires_unix_ms"`
	OutOfSync string `json:"out_of_sync,omitempty"`
	ECState   bool   `json:"ec_state,omitempty"`
	Serial    uint64 `json:"serial,omitempty"`
}

// Request asks for a new lease or renews the current one. A 1.4 member sends only Node,
// Epoch and TTLms. The holder may change OutOfSync and ECState together with a renewal.
type Request struct {
	Node      string   `json:"node"`
	Epoch     uint64   `json:"epoch,string"`
	TTLms     int64    `json:"ttl_ms"`
	Features  []string `json:"features,omitempty"`
	Serial    uint64   `json:"serial,omitempty"`
	OutOfSync *string  `json:"out_of_sync,omitempty"`
	ECState   *bool    `json:"ec_state,omitempty"`
}

type reply struct {
	Holder      string `json:"holder"`
	Epoch       uint64 `json:"epoch,string"`
	ExpiresInMS int64  `json:"expires_in_ms"`
	OutOfSync   string `json:"out_of_sync,omitempty"`
	ECState     bool   `json:"ec_state,omitempty"`
}

// Server grants and renews leases.
type Server struct {
	mu   sync.Mutex
	path string
	cur  Lease
}

// NewServer loads the lease record from dir.
func NewServer(dir string) (*Server, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if err := syncDir(filepath.Dir(dir)); err != nil {
		return nil, err
	}
	s := &Server{path: filepath.Join(dir, "lease.json")}
	raw, err := os.ReadFile(s.path)
	switch {
	case err == nil:
		if err := json.Unmarshal(raw, &s.cur); err != nil {
			return nil, err
		}
	case !os.IsNotExist(err):
		return nil, err
	}
	return s, nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/healthz":
		writeJSON(w, http.StatusOK, map[string]any{"ready": true, "role": "witness"})
	case r.URL.Path == "/v1/lease" && r.Method == http.MethodGet:
		s.mu.Lock()
		cur := s.cur
		s.mu.Unlock()
		writeJSON(w, http.StatusOK, toReply(cur))
	case r.URL.Path == "/v1/lease" && r.Method == http.MethodPost:
		var req Request
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req); err != nil || req.Node == "" || req.TTLms <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "INVALID_ARGUMENT"})
			return
		}
		code, rep := s.acquire(req)
		writeJSON(w, code, rep)
	default:
		writeJSON(w, http.StatusNotFound, map[string]any{"code": "NOT_FOUND"})
	}
}

func (s *Server) acquire(req Request) (int, reply) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UnixMilli()
	// The holder numbers its requests: one that was delayed on the way must not undo what a
	// later one recorded.
	renew := req.Node == s.cur.Holder && req.Epoch == s.cur.Epoch && s.cur.Expires > now && req.Serial >= s.cur.Serial
	takeover := s.cur.Expires <= now && req.Epoch > s.cur.Epoch && req.Node != s.cur.OutOfSync
	capable := !s.cur.ECState || slices.Contains(req.Features, featureEC)
	update := req.OutOfSync != nil || req.ECState != nil
	if !renew && !takeover || !capable || update && !renew || req.OutOfSync != nil && *req.OutOfSync == req.Node {
		return http.StatusConflict, toReply(s.cur)
	}
	next := Lease{Holder: req.Node, Epoch: req.Epoch, Expires: now + req.TTLms, OutOfSync: s.cur.OutOfSync,
		ECState: s.cur.ECState, Serial: req.Serial}
	if req.OutOfSync != nil {
		next.OutOfSync = *req.OutOfSync
	}
	if req.ECState != nil {
		next.ECState = *req.ECState
	}
	if err := s.persist(next); err != nil {
		return http.StatusServiceUnavailable, toReply(s.cur)
	}
	s.cur = next
	return http.StatusOK, toReply(next)
}

func toReply(l Lease) reply {
	left := max(0, l.Expires-time.Now().UnixMilli())
	return reply{Holder: l.Holder, Epoch: l.Epoch, ExpiresInMS: left, OutOfSync: l.OutOfSync, ECState: l.ECState}
}

func (s *Server) persist(l Lease) error {
	raw, err := json.Marshal(l)
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(raw); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(s.path))
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// Client is used by metadata members.
type Client struct {
	URL  string
	HTTP *http.Client
}

// Acquire requests or renews the lease. granted is false when the witness refused; the
// returned lease is the witness's record in both cases.
func (c *Client) Acquire(req Request) (granted bool, lease Lease, err error) {
	body, err := json.Marshal(req)
	if err != nil {
		return false, Lease{}, err
	}
	resp, err := c.HTTP.Post(c.URL+"/v1/lease", "application/json", bytes.NewReader(body))
	if err != nil {
		return false, Lease{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusConflict {
		return false, Lease{}, fmt.Errorf("witness replied %d", resp.StatusCode)
	}
	lease, err = readLease(resp.Body)
	return err == nil && resp.StatusCode == http.StatusOK, lease, err
}

// Current returns the witness's view of the lease.
func (c *Client) Current() (Lease, error) {
	resp, err := c.HTTP.Get(c.URL + "/v1/lease")
	if err != nil {
		return Lease{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return Lease{}, fmt.Errorf("witness replied %d", resp.StatusCode)
	}
	return readLease(resp.Body)
}

func readLease(body io.Reader) (Lease, error) {
	var rep reply
	if err := json.NewDecoder(body).Decode(&rep); err != nil {
		return Lease{}, err
	}
	return Lease{Holder: rep.Holder, Epoch: rep.Epoch, Expires: time.Now().UnixMilli() + rep.ExpiresInMS,
		OutOfSync: rep.OutOfSync, ECState: rep.ECState}, nil
}
