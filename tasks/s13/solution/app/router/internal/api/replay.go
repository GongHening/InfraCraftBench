// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Store the wire representation, including all SSE frames and the original
// completion id. Only the per-attempt request id header changes on replay.
type cachedResponse struct {
	Header             http.Header
	Body               []byte
	Model              string
	Prompt, Completion int
}

type unit struct {
	Signature [32]byte
	Attempt   int
	Admitted  time.Time
	Response  *cachedResponse
	busy      bool
}

type replayStore struct {
	mu        sync.Mutex
	units     map[string]*unit
	dir       string
	nextSweep time.Time
}

func (s *replayStore) init(dataDir string) error {
	s.units = make(map[string]*unit)
	if dataDir == "" { // Standalone runs without the node agent's data volume.
		return nil
	}
	s.dir = filepath.Join(dataDir, "router", "replay")
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return err
	}
	files, err := os.ReadDir(s.dir)
	if err != nil {
		return err
	}
	for _, file := range files {
		path := filepath.Join(s.dir, file.Name())
		if strings.HasSuffix(file.Name(), ".tmp") {
			os.Remove(path) // Killed before committing this response.
			continue
		}
		if !strings.HasSuffix(file.Name(), ".json") {
			continue
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var u unit
		if err := json.Unmarshal(raw, &u); err != nil || u.Response == nil || u.Admitted.IsZero() {
			return fmt.Errorf("invalid replay record %s", file.Name())
		}
		s.units[file.Name()] = &u
	}
	s.sweep(time.Now())
	return nil
}

func (s *replayStore) sweep(now time.Time) {
	for name, u := range s.units {
		if !u.busy && now.Sub(u.Admitted) >= time.Hour {
			delete(s.units, name)
			if s.dir != "" && u.Response != nil {
				os.Remove(filepath.Join(s.dir, name))
			}
		}
	}
	s.nextSweep = now.Add(time.Minute)
}

func (s *replayStore) begin(name string, body []byte, now time.Time) (*unit, bool) {
	digest := sha256.Sum256(body)
	s.mu.Lock()
	defer s.mu.Unlock()
	if !now.Before(s.nextSweep) {
		s.sweep(now)
	}
	u := s.units[name]
	if u == nil || (!u.busy && now.Sub(u.Admitted) >= time.Hour) {
		u = &unit{Signature: digest, Admitted: now}
		s.units[name] = u
	}
	if u.busy || u.Signature != digest {
		return nil, false
	}
	if u.Response == nil {
		u.busy = true
		u.Attempt++
	}
	return u, true
}

// A definite refusal must not reserve a key or start its billing window.
func (s *replayStore) end(name string, u *unit, admitted bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.units[name] != u {
		return // commit already replaced the reservation.
	}
	if !admitted && u.Attempt == 1 {
		delete(s.units, name)
	} else {
		u.busy = false
	}
}

// Write before sending the JSON response or the final SSE frames. Rename
// publishes a complete record atomically across a router process restart.
// The reservation excludes another writer for this key during disk I/O.
func (s *replayStore) commit(name string, u *unit, result *cachedResponse) error {
	done := *u
	done.busy, done.Response = false, result
	if s.dir != "" {
		data, err := json.Marshal(&done)
		if err != nil {
			return err
		}
		path := filepath.Join(s.dir, name)
		if err := os.WriteFile(path+".tmp", data, 0600); err != nil {
			return err
		}
		if err := os.Rename(path+".tmp", path); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.units[name] = &done
	s.mu.Unlock()
	return nil
}
