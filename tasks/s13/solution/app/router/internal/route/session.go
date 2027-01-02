// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package route

import (
	"context"
	"errors"
	"math"
	"time"

	"halyard/router/internal/tmpl"
)

// ErrUnknownModel is returned for a model that no request can name now.
var ErrUnknownModel = errors.New("model not found")

const (
	sessionLifetime = 600 * time.Second // without a request (rollout.md Section 3)
	sweepInterval   = time.Minute
)

// Binding is the release of a session in the form that outlives the process.
type Binding struct {
	Session    string
	Release    string
	Generation int64
	Seen       time.Time
}

// session is the release of one session. The choice is tentative until a client can have seen a response with it.
type session struct {
	release string
	canary  Canary        // in effect when the release was chosen
	seen    time.Time     // admission of the latest confirmed or ended request, zero for a tentative choice
	running int           // admitted requests that have not ended
	settled chan struct{} // closed when a tentative choice is confirmed or given up, nil without waiting requests
}

// settle wakes the requests that wait for the choice. The caller holds Pool.mu.
func (s *session) settle() {
	if s.settled != nil {
		close(s.settled)
		s.settled = nil
	}
}

// touch starts the lifetime of the session again. The caller holds Pool.mu.
func (s *session) touch(admitted time.Time) {
	if admitted.After(s.seen) {
		s.seen = admitted
	}
}

// Admission is the assignment of a request to a release. End has to follow it.
type Admission struct {
	Release tmpl.Release
	Adapter string // adapter release, "" without one

	pool       *Pool
	session    *session // nil for a request that is its own session or names a release
	key        string
	generation int64
	at         time.Time
}

// Admit assigns a request to a release. model is a model name of the API and key names the session, "" for a request
// that is its own session. Requests of a session share the release that the first one gets.
// An interrupted stream can resume its original release and refresh a matching live binding,
// but must never revive an expired session or replace a new binding.
func (p *Pool) Admit(ctx context.Context, model, key, original string) (*Admission, error) {
	named, ok := p.catalog.Model(model)
	if !ok {
		return nil, ErrUnknownModel
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	a := &Admission{pool: p, key: key}
	release := named.Release
	if original != "" {
		release = original
	}
	switch {
	case release != "":
		if release != p.routing.Stable && release != p.routing.Canary.Release {
			return nil, ErrUnknownModel
		}
		if original != "" && named.Release == "" && key != "" {
			if s := p.sessions[key]; s != nil && !s.seen.IsZero() && s.release == release && !s.expired(time.Now()) {
				s.running++
				a.session = s
			}
		}
	case key == "":
		release = p.assign()
	default:
		s, err := p.join(ctx, key)
		if err != nil {
			return nil, err
		}
		a.session, release = s, s.release
	}
	a.Release, _ = p.catalog.Lookup(release) // check has made sure that it exists
	a.Adapter = p.catalog.Adapter(release, named.Adapter)
	a.generation, a.at = p.routing.Generation, time.Now()
	return a, nil
}

// join adds a running request to the session. The caller holds p.mu, which join gives up while it waits: if the
// rollout has changed since a tentative choice was made, only the fate of the requests that share the choice shows
// whether it stands.
func (p *Pool) join(ctx context.Context, key string) (*session, error) {
	s := p.sessions[key]
	for s != nil && s.seen.IsZero() && s.canary != p.routing.Canary {
		if s.settled == nil {
			s.settled = make(chan struct{})
		}
		settled := s.settled
		p.mu.Unlock()
		select {
		case <-settled:
		case <-ctx.Done():
		}
		p.mu.Lock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s = p.sessions[key]
	}
	now := time.Now()
	if s == nil || s.expired(now) {
		p.sweep(now)
		s = &session{release: p.assign(), canary: p.routing.Canary}
		p.sessions[key] = s
	}
	s.running++
	return s, nil
}

// assign chooses the release of a new session. Steps of the golden ratio spread the phases evenly over [0, 1), so the
// share of the new release is close to its weight after a few sessions already. The caller holds p.mu.
func (p *Pool) assign() string {
	_, p.phase = math.Modf(p.phase + math.Phi)
	if p.phase*100 < float64(p.routing.Canary.Weight) {
		return p.routing.Canary.Release
	}
	return p.routing.Stable
}

func (s *session) expired(now time.Time) bool {
	return s.running == 0 && now.Sub(s.seen) >= sessionLifetime
}

// sweep forgets expired sessions once in a while. The caller holds p.mu.
func (p *Pool) sweep(now time.Time) {
	if now.Before(p.nextSweep) {
		return
	}
	for key, s := range p.sessions {
		if s.expired(now) {
			delete(p.sessions, key)
		}
	}
	p.nextSweep = now.Add(sweepInterval)
}

// Restore takes up the bindings that an earlier process has stored.
func (p *Pool) Restore(bindings []Binding) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, b := range bindings {
		s := p.sessions[b.Session]
		if b.Generation == p.routing.Generation && (s == nil || s.seen.Before(b.Seen)) {
			p.sessions[b.Session] = &session{release: b.Release, seen: b.Seen}
		}
	}
}

// Binding returns what Confirm will make final, nil for a request that does not belong to a session.
func (a *Admission) Binding() *Binding {
	if a.session == nil {
		return nil
	}
	return &Binding{Session: a.key, Release: a.Release.Name, Generation: a.generation, Seen: a.at}
}

// Confirm makes the release of the session final. The client is about to see the beginning of a response with it.
func (a *Admission) Confirm() {
	if a.session == nil {
		return
	}
	a.pool.mu.Lock()
	defer a.pool.mu.Unlock()
	a.session.touch(a.at)
	a.session.settle()
}

// End takes the request out of its session. A choice that no request has confirmed ends with the last one.
func (a *Admission) End() {
	s := a.session
	if s == nil {
		return
	}
	a.pool.mu.Lock()
	defer a.pool.mu.Unlock()
	s.running--
	switch {
	case !s.seen.IsZero():
		s.touch(a.at)
	case s.running == 0:
		s.settle()
		if a.pool.sessions[a.key] == s { // not after a rollback or finalize
			delete(a.pool.sessions, a.key)
		}
	}
}
