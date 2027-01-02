// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// unitPeriod is the time after its first admission for which a key names the same unit.
const unitPeriod = time.Hour

type Result struct {
	Prompt int
	Tokens []string
	Finish string
}
type Unit struct {
	Tenant, Key, Tag, Model, ID string
	Admitted                    int64
	Payload                     json.RawMessage
	LastNode                    string   // where it ran last
	EnginePID                   string   `json:",omitempty"` // the process there, if it broke the stream off
	Checkpoint                  []uint32 `json:",omitempty"`
	Output                      *Result  `json:",omitempty"`
}
type Charge struct {
	Tenant     string `json:"tenant"`
	Key        string `json:"key"`
	Tag        string `json:"request_id"`
	Model      string `json:"model"`
	Admitted   int64  `json:"admitted_ms"`
	Prompt     int    `json:"prompt_tokens"`
	Completion int    `json:"completion_tokens"`
}

// restoreAdmissions recovers the current UTC minute from the same durable units used
// for replay, including units that billing has yet to acknowledge.
func (s *Server) restoreAdmissions() error {
	path := filepath.Join(s.data, "legacy-admissions.json")
	// Billing publishes this file once, after migrating the shared volume. On
	// subsequent starts the gateway can read it even when billing is unreachable.
	raw, err := os.ReadFile(path)
	for until := time.Now().Add(10 * time.Second); os.IsNotExist(err) && s.cfg.Billing != "" && time.Now().Before(until); {
		time.Sleep(25 * time.Millisecond)
		raw, err = os.ReadFile(path)
	}
	var legacy []Charge
	if err == nil {
		if err := json.Unmarshal(raw, &legacy); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) || s.cfg.Billing != "" {
		return err
	}
	now := time.Now()
	minute := now.Truncate(time.Minute)
	current := make(map[string]string)
	for _, row := range legacy {
		name := unitName(row.Tenant, row.Key)
		if row.Admitted+unitPeriod.Milliseconds() > now.UnixMilli() {
			s.legacy[name] = row.Admitted
		}
		if row.Admitted >= minute.UnixMilli() {
			current[name] = row.Tenant
		}
	}
	entries, err := os.ReadDir(filepath.Join(s.data, "streams"))
	if err != nil {
		return err
	}
	if len(entries) != 0 {
		s.renewAfter = now.Add(leaseTime + stepMargin)
	}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if info.ModTime().Before(minute) {
			continue
		}
		name := strings.TrimSuffix(entry.Name(), ".json")
		var u Unit
		if err := s.load(name, &u); err != nil {
			return err
		}
		if u.Admitted >= minute.UnixMilli() {
			current[name] = u.Tenant
		}
	}
	for _, tenant := range current {
		w := s.quota[tenant]
		w.minute = minute.Unix() / 60
		w.used++
		s.quota[tenant] = w
	}
	return nil
}

// unitLock lets the calls of one unit take turns.
type unitLock struct {
	held  chan struct{}
	users int // calls that hold the lock or wait for it
}

func (s *Server) lockUnit(ctx context.Context, name string) (unlock func(), err error) {
	s.mu.Lock()
	lock := s.units[name]
	if lock == nil {
		lock = &unitLock{held: make(chan struct{}, 1)}
		s.units[name] = lock
	}
	lock.users++
	s.mu.Unlock()
	leave := func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		lock.users--
		if lock.users == 0 {
			delete(s.units, name)
		}
	}
	select {
	case lock.held <- struct{}{}:
		return func() { <-lock.held; leave() }, nil
	case <-ctx.Done():
		leave()
		return nil, ctx.Err()
	}
}

func (s *Server) unitFile(name string) string {
	return filepath.Join(s.data, "streams", name+".json")
}

// load reads a stored unit. Without one it leaves u empty.
func (s *Server) load(name string, u *Unit) error {
	*u = Unit{}
	raw, err := os.ReadFile(s.unitFile(name))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, u)
}

func (s *Server) save(name string, u *Unit) error { return atomicFile(s.unitFile(name), u) }

func atomicFile(path string, value any) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".pending-")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	err = json.NewEncoder(f).Encode(value)
	if err == nil {
		err = f.Sync()
	}
	ce := f.Close()
	if err != nil {
		return err
	}
	if ce != nil {
		return ce
	}
	if err = os.Rename(name, path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// expireUnits removes the files of units whose period is over.
func (s *Server) expireUnits() {
	for ; ; time.Sleep(10 * time.Minute) {
		paths, err := filepath.Glob(s.unitFile("*"))
		if err != nil {
			log.Printf("list units: %v", err)
		}
		for _, path := range paths {
			if expired(path) {
				s.removeUnit(strings.TrimSuffix(filepath.Base(path), ".json"))
			}
		}
	}
}

// expired relies on the time of the last write, which is never before the admission of the unit.
func expired(path string) bool {
	info, err := os.Stat(path)
	return err == nil && time.Since(info.ModTime()) > unitPeriod
}

func (s *Server) removeUnit(name string) {
	unlock, err := s.lockUnit(context.Background(), name)
	if err != nil {
		return
	}
	defer unlock()
	// A call can have started a new unit in the meantime.
	if path := s.unitFile(name); expired(path) {
		if err := os.Remove(path); err != nil {
			log.Printf("remove unit: %v", err)
		}
	}
}

// charge puts the usage of a unit into the outbox, from where it reaches billing even after a restart.
func (s *Server) charge(u *Unit, prompt, count int) error {
	if count == 0 {
		return nil
	}
	name := fmt.Sprintf("%016x-%s.json", time.Now().UnixNano(), identifier())
	record := Charge{u.Tenant, u.Key, u.Tag, u.Model, u.Admitted, prompt, count}
	if err := atomicFile(filepath.Join(s.data, "outbox", name), record); err != nil {
		return err
	}
	select {
	case s.due <- struct{}{}:
	default:
	}
	return nil
}

// deliver keeps sending the outbox until billing has confirmed every record. A repeated record does no
// harm, because billing counts a unit once.
func (s *Server) deliver() {
	pause := 50 * time.Millisecond
	for {
		if s.flushOutbox() {
			pause = 50 * time.Millisecond
			<-s.due
			continue
		}
		time.Sleep(pause)
		pause = min(2*pause, 2*time.Second)
	}
}

// flushOutbox sends each record once and reports whether the outbox is empty now.
func (s *Server) flushOutbox() bool {
	directory := filepath.Join(s.data, "outbox")
	entries, err := os.ReadDir(directory)
	if err != nil {
		log.Printf("read outbox: %v", err)
		return false
	}
	empty := true
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".json") {
			continue // still being written
		}
		path := filepath.Join(directory, entry.Name())
		record, err := os.ReadFile(path)
		if err != nil {
			log.Printf("read usage: %v", err)
			empty = false
			continue
		}
		status, err := s.report(record)
		if err != nil {
			return false // billing is unreachable for the other records too
		}
		if status != http.StatusOK || os.Remove(path) != nil {
			empty = false
		}
	}
	return empty
}

func (s *Server) report(record []byte) (status int, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "POST", s.cfg.Billing+"/internal/usage", bytes.NewReader(record))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := s.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	return response.StatusCode, nil
}
