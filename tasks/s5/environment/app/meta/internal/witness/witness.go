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
	"sync"
	"time"
)

// Lease is the durable witness record.
type Lease struct {
	Holder  string `json:"holder"`
	Epoch   uint64 `json:"epoch,string"`
	Expires int64  `json:"expires_unix_ms"`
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

type request struct {
	Node  string `json:"node"`
	Epoch uint64 `json:"epoch,string"`
	TTLms int64  `json:"ttl_ms"`
}

type reply struct {
	Holder      string `json:"holder"`
	Epoch       uint64 `json:"epoch,string"`
	ExpiresInMS int64  `json:"expires_in_ms"`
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
		var req request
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

func (s *Server) acquire(req request) (int, reply) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UnixMilli()
	renew := req.Node == s.cur.Holder && req.Epoch == s.cur.Epoch
	takeover := s.cur.Expires <= now && req.Epoch > s.cur.Epoch
	if !renew && !takeover {
		return http.StatusConflict, toReply(s.cur)
	}
	next := Lease{Holder: req.Node, Epoch: req.Epoch, Expires: now + req.TTLms}
	if err := s.persist(next); err != nil {
		return http.StatusServiceUnavailable, toReply(s.cur)
	}
	s.cur = next
	return http.StatusOK, toReply(next)
}

func toReply(l Lease) reply {
	left := l.Expires - time.Now().UnixMilli()
	if left < 0 {
		left = 0
	}
	return reply{Holder: l.Holder, Epoch: l.Epoch, ExpiresInMS: left}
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
	return os.Rename(tmp, s.path)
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

// Acquire requests or renews the lease. ok is false when another member holds it.
func (c *Client) Acquire(node string, epoch uint64, ttl time.Duration) (bool, Lease, error) {
	body, err := json.Marshal(request{Node: node, Epoch: epoch, TTLms: ttl.Milliseconds()})
	if err != nil {
		return false, Lease{}, err
	}
	resp, err := c.HTTP.Post(c.URL+"/v1/lease", "application/json", bytes.NewReader(body))
	if err != nil {
		return false, Lease{}, err
	}
	defer resp.Body.Close()
	var rep reply
	if err := json.NewDecoder(resp.Body).Decode(&rep); err != nil {
		return false, Lease{}, err
	}
	lease := Lease{Holder: rep.Holder, Epoch: rep.Epoch, Expires: time.Now().UnixMilli() + rep.ExpiresInMS}
	switch resp.StatusCode {
	case http.StatusOK:
		return true, lease, nil
	case http.StatusConflict:
		return false, lease, nil
	default:
		return false, lease, fmt.Errorf("witness replied %d", resp.StatusCode)
	}
}

// Current returns the witness's view of the lease.
func (c *Client) Current() (Lease, error) {
	resp, err := c.HTTP.Get(c.URL + "/v1/lease")
	if err != nil {
		return Lease{}, err
	}
	defer resp.Body.Close()
	var rep reply
	if err := json.NewDecoder(resp.Body).Decode(&rep); err != nil {
		return Lease{}, err
	}
	return Lease{Holder: rep.Holder, Epoch: rep.Epoch, Expires: time.Now().UnixMilli() + rep.ExpiresInMS}, nil
}
