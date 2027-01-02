// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"halyard/router/internal/billing"
	"halyard/router/internal/durable"
	"halyard/router/internal/route"
)

const (
	unitLifetime  = time.Hour // from the first admission (billing.md Section 1)
	sweepInterval = time.Minute
)

// response is a completed response as it went over the wire: the JSON body or every SSE event. Only the request id
// header differs when it is sent again.
type response struct {
	Header             http.Header
	Body               []byte
	Prompt, Completion int
}

// record is what has to be known about a billing unit after a restart. One file holds all of it, so a response is
// never stored without its usage event and the release of its session.
type record struct {
	Signature [32]byte // of the request body
	Admitted  time.Time
	Attempt   int             // number of the latest attempt
	Serving   *tuple          `json:",omitempty"` // fixed before the first event, even without a session
	Response  *response       `json:",omitempty"`
	Sessions  []route.Binding `json:",omitempty"` // of the attempts, one for each session
	Usage     []billing.Usage `json:",omitempty"` // events that the ledger has not answered
}

// bind takes the release of a session into the record. The session is not part of the identity of a request, so the
// attempts of a unit can belong to several.
func (r *record) bind(session *route.Binding) {
	if session == nil {
		return
	}
	bindings := []route.Binding{*session}
	for _, b := range r.Sessions {
		if b.Session != session.Session {
			bindings = append(bindings, b)
		}
	}
	r.Sessions = bindings
}

type unit struct {
	name   string // also of the file
	record        // guarded by unitStore.mu
	busy   bool   // an attempt is running
	stored bool   // there is a file

	disk sync.Mutex // serializes the writes of the file
}

// unitStore keeps the billing units of the last hour in memory and in one file for each unit of which a client has seen
// a part of a response or an attempt has ended.
type unitStore struct {
	dir string

	mu        sync.Mutex
	units     map[string]*unit
	nextSweep time.Time
}

// openUnits reads the units that an earlier process has stored in dir.
func openUnits(dir string, now time.Time) (*unitStore, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	s := &unitStore{dir: dir, units: make(map[string]*unit, len(files))}
	for _, file := range files {
		path := filepath.Join(dir, file.Name())
		if strings.HasSuffix(path, durable.Partial) {
			os.Remove(path)
			continue
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		u := &unit{name: file.Name(), stored: true}
		if err := json.Unmarshal(raw, &u.record); err != nil {
			// One damaged file must not keep the router from serving.
			log.Printf("unit %s is unreadable: %v", file.Name(), err)
			continue
		}
		s.units[u.name] = u
	}
	s.sweep(now)
	return s, nil
}

// pending is a usage event that the ledger has not answered.
type pending struct {
	unit  *unit
	event billing.Usage
}

// unfinished returns the releases of the stored sessions and the events that still have to reach the ledger.
func (s *unitStore) unfinished() (sessions []route.Binding, events []pending) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, u := range s.units {
		sessions = append(sessions, u.Sessions...)
		for _, event := range u.Usage {
			events = append(events, pending{u, event})
		}
	}
	return sessions, events
}

// unitName identifies the unit of a tenant's key. It is safe as a file name, which a key is not.
func unitName(tenant, key string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(tenant+"\x00"+key)))
}

// begin takes a request into its unit. It returns the stored response of a completed unit. Otherwise it reserves the
// unit for a new attempt, which the caller has to finish with end, and returns the number of the attempt. ok is false
// if the unit belongs to another body or another attempt is still running.
func (s *unitStore) begin(name string, body []byte, now time.Time) (u *unit, stored *response, attempt int, ok bool) {
	signature := sha256.Sum256(body)
	s.mu.Lock()
	defer s.mu.Unlock()
	if !now.Before(s.nextSweep) {
		s.sweep(now)
	}
	u = s.units[name]
	if u == nil {
		u = &unit{name: name}
		s.units[name] = u
	}
	if !u.busy && (u.Attempt == 0 || now.Sub(u.Admitted) >= unitLifetime) {
		// The key opens a new unit. Events of the one before still have to reach the ledger.
		u.record = record{Signature: signature, Admitted: now, Usage: u.Usage}
	}
	if u.Signature != signature || (u.busy && u.Response == nil) {
		return nil, nil, 0, false
	}
	if u.Response != nil {
		return u, u.Response, 0, true
	}
	u.busy = true
	u.Attempt++
	return u, nil, u.Attempt, true
}

// end gives the reservation back. An attempt that was not executed does not count, and a unit without attempts
// neither keeps its key nor starts its lifetime.
func (s *unitStore) end(u *unit, executed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u.busy = false
	if !executed {
		u.Attempt--
		if u.Attempt == 0 && len(u.Usage) == 0 {
			s.forget(u)
		}
	}
}

// update changes the record of a unit, first in the file and then in memory. If the file cannot be written nothing
// changes. With onDisk the file also survives a crash of the node. change is called for both copies, so it must
// replace slices and pointers and not what they refer to.
func (s *unitStore) update(u *unit, onDisk bool, change func(*record)) error {
	u.disk.Lock()
	defer u.disk.Unlock()
	s.mu.Lock()
	next := u.record
	s.mu.Unlock()
	change(&next)
	data, err := json.Marshal(&next)
	if err != nil {
		return err
	}
	if err := durable.Replace(filepath.Join(s.dir, u.name), data, onDisk); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	change(&u.record)
	u.stored = true
	return nil
}

// announce stores the unit before the client of the running attempt sees the first event of a stream. From then on the
// key stands for the body, and the session has its release. The file outlives the process. Waiting for the disk as well
// would delay the first token of every stream.
func (s *unitStore) announce(u *unit, serving tuple, session *route.Binding) error {
	return s.update(u, false, func(r *record) {
		r.Serving = &serving
		r.bind(session)
	})
}

// complete stores the response of the running attempt together with its usage event and the release of its session.
func (s *unitStore) complete(u *unit, result *response, session *route.Binding, event billing.Usage) error {
	return s.update(u, true, func(r *record) {
		r.bind(session)
		r.Response, r.Usage = result, append(slices.Clip(r.Usage), event)
	})
}

// interrupt stores the usage event of an attempt without a complete response.
func (s *unitStore) interrupt(u *unit, event billing.Usage) error {
	return s.update(u, true, func(r *record) { r.Usage = append(slices.Clip(r.Usage), event) })
}

// answered removes an event that the ledger has answered. A crash can bring it back, and the ledger will then
// recognize it as a duplicate, so this is not worth waiting for the disk.
func (s *unitStore) answered(u *unit, id string) error {
	return s.update(u, false, func(r *record) {
		var rest []billing.Usage
		for _, event := range r.Usage {
			if event.EventID != id {
				rest = append(rest, event)
			}
		}
		r.Usage = rest
	})
}

// sweep forgets the units whose lifetime is over. The caller holds s.mu.
func (s *unitStore) sweep(now time.Time) {
	for _, u := range s.units {
		if !u.busy && len(u.Usage) == 0 && now.Sub(u.Admitted) >= unitLifetime {
			s.forget(u)
		}
	}
	s.nextSweep = now.Add(sweepInterval)
}

// forget removes a unit and its file. The caller holds s.mu.
func (s *unitStore) forget(u *unit) {
	delete(s.units, u.name)
	if u.stored {
		os.Remove(filepath.Join(s.dir, u.name))
	}
}
