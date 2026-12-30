// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// An engine samples only while it holds a lease, which the gateway keeps renewing. An engine that lost
// its network therefore stops by itself, and the gateway can tell from the clock when the streams of
// a silent engine may continue on another one. Leases end at an absolute time, like the deadlines of
// the calls, so the clocks of the nodes have to agree. A small difference is covered by stepMargin.
const (
	controlPort   = "8101" // the engines' port for lease renewals
	leaseTime     = 2 * time.Second
	renewInterval = 200 * time.Millisecond
	renewTimeout  = 400 * time.Millisecond
	// An execution that has to stop still finishes the device step that it is in.
	stepMargin = time.Second
	// How long a v2 stream waits for its engine to come back before another device loads v2.
	restartWait = 3 * time.Second
)

type replicaState struct {
	Replica
	control     string // URL for lease renewals
	active      map[*dispatch]struct{}
	latency     time.Duration // moving average of the time for one token
	dispatched  time.Time     // start of the latest dispatch
	unavailable time.Time     // end of the pause after a broken dispatch
	reserved    time.Time     // the replica is kept for v2 until then
	lease       time.Time     // end of the lease that the engine confirmed
	pid         string        // process that confirmed it
	resident    string        // release that its device holds
}

// dispatch is one execution of a call on an engine.
type dispatch struct {
	replica *replicaState
	release string
	class   string
	expiry  time.Time // deadline of the call
	lease   time.Time // lease of the engine when it was chosen
	pid     string
	ctx     context.Context
	stop    context.CancelFunc
}

// watch keeps up the lease of one engine. It calls known when the engine has answered or can no
// longer be sampling.
func (s *Server) watch(r *replicaState, known func()) {
	heard := time.Now() // when the last answered renewal was sent
	for {
		// The lease ends a fixed time after the last answer. An engine that receives the renewals but
		// cannot answer them loses it like one that receives nothing.
		sent, until := time.Now(), heard.Add(leaseTime)
		pid, resident, err := s.renew(r.control, until)
		if err != nil {
			if time.Since(until) > stepMargin {
				s.lost(r)
				known()
			}
			time.Sleep(50 * time.Millisecond)
			continue
		}
		heard = sent
		s.mu.Lock()
		if r.pid != pid {
			r.unavailable = time.Time{} // the pause was for the previous process
		}
		r.lease, r.pid, r.resident = until, pid, resident
		s.mu.Unlock()
		// After an interruption the first answer only tells that the engine is back. The next renewal
		// gives it a lease.
		if time.Now().Before(until) {
			known()
			time.Sleep(renewInterval)
		}
	}
}

// renew offers the engine a lease and returns the process and the release that it answers with.
func (s *Server) renew(control string, until time.Time) (pid, resident string, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), renewTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "POST", control, nil)
	if err != nil {
		return "", "", err
	}
	req.Header.Set("X-Cinder-Lease-Until-Ms", strconv.FormatInt(until.UnixMilli(), 10))
	response, err := s.http.Do(req)
	if err != nil {
		return "", "", err
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("lease renewal: %s", response.Status)
	}
	return response.Header.Get("X-Cinder-Engine-Pid"), response.Header.Get("X-IDD-Release"), nil
}

// lost ends the dispatches of an engine whose lease has run out.
func (s *Server) lost(r *replicaState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for d := range r.active {
		d.stop()
	}
}

// ready reports whether every engine holds a lease.
func (s *Server) ready() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for _, r := range s.replicas {
		if !now.Before(r.lease) {
			return false
		}
	}
	return true
}

// choose reserves a replica for the call, except on the node to avoid. Without a free one it returns
// the seconds after which one should be free.
func (s *Server) choose(ctx context.Context, c *call, avoid string) (*dispatch, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	candidates := s.replicas
	if c.release == releaseV2 {
		candidates = s.home(now, avoid)
	}
	fastest := time.Duration(0)
	for _, r := range s.replicas {
		if r.latency > 0 && (fastest == 0 || r.latency < fastest) {
			fastest = r.latency
		}
	}
	if fastest == 0 {
		fastest = 12 * time.Millisecond
	}
	var best *replicaState
	var bestScore float64
	var earliest, nextProbe time.Time
	for _, r := range candidates {
		if !now.Before(r.lease) || r.Node == avoid || c.release != releaseV2 && now.Before(r.reserved) {
			continue
		}
		latency := r.latency
		if latency == 0 {
			latency = fastest
		}
		available := r.unavailable
		// A slow replica gets one call in 8 s, which shows whether it has recovered.
		slow := len(candidates) > 1 && latency > fastest*2 && latency > 24*time.Millisecond
		if slow {
			available = latest(available, r.dispatched.Add(8*time.Second))
		}
		free, drained := r.room(c)
		if !free {
			available = latest(available, drained)
		}
		if !free || now.Before(available) {
			if c.release == releaseV2 {
				r.reserved = latest(r.reserved, available) // let the v1 calls run out
			}
			if slow {
				if nextProbe.IsZero() || available.Before(nextProbe) {
					nextProbe = available
				}
			} else if earliest.IsZero() || available.Before(earliest) {
				earliest = available
			}
			continue
		}
		score := float64(len(r.active)+1) * float64(latency)
		if slow {
			score = 0
		}
		if r.resident != c.release {
			// Loading another release stops the device for seconds. Do that only if nothing else is free.
			score += float64(time.Hour)
		}
		if best == nil || score < bestScore {
			best, bestScore = r, score
		}
	}
	if best == nil {
		if earliest.IsZero() {
			earliest = nextProbe
		}
		wait := int((earliest.Sub(now) + time.Second - 1) / time.Second)
		return nil, min(60, max(1, wait))
	}
	d := &dispatch{replica: best, release: c.release, class: c.class, expiry: c.deadline, lease: best.lease, pid: best.pid}
	d.ctx, d.stop = context.WithCancel(ctx)
	best.active[d] = struct{}{}
	best.dispatched = now
	if c.release == releaseV2 {
		best.reserved = latest(best.reserved, c.deadline)
	}
	return d, 0
}

// home returns the replica for v2 calls, if there is one. They all share it, because a device that
// loads v2 no longer serves v1.
func (s *Server) home(now time.Time, avoid string) []*replicaState {
	var home *replicaState
	homeRank := 0
	for _, r := range s.replicas {
		if !now.Before(r.lease) || r.Node == avoid {
			continue
		}
		rank := len(r.active)
		if now.Before(r.reserved) {
			rank = -1
		}
		if r.resident == releaseV2 {
			rank = -2
		}
		if home == nil || rank <= homeRank {
			home, homeRank = r, rank
		}
	}
	if home == nil {
		return nil
	}
	return []*replicaState{home}
}

// room reports whether the replica can take the call now, and when its present calls have ended at
// the latest. The first of them may end earlier, but other calls are waiting for that slot too.
func (r *replicaState) room(c *call) (free bool, drained time.Time) {
	limit, classLimit := 16, 13
	if c.class == "batch" {
		classLimit = 3
	}
	if c.streamID != "" || c.release == releaseV2 {
		limit, classLimit = 25, 25
	}
	sameClass, otherRelease := 0, false
	for d := range r.active {
		if d.class == c.class {
			sameClass++
		}
		if d.release != c.release {
			otherRelease = true // an engine loads another release only when it is idle
		}
		drained = latest(drained, d.expiry)
	}
	return len(r.active) < limit && sameClass < classLimit && !otherRelease, drained
}

// release frees the slot of a dispatch. If the engine broke it off, the replica gets no calls until
// its lease tells whether it is still there.
func (s *Server) release(d *dispatch, broken bool) {
	d.stop()
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(d.replica.active, d)
	if broken && d.pid == d.replica.pid {
		d.replica.unavailable = time.Now().Add(leaseTime)
	}
}

// sample updates the latency of a replica with the time that a token took.
func (s *Server) sample(r *replicaState, interval time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.latency == 0 {
		r.latency = interval
	} else {
		r.latency = (7*r.latency + interval) / 8
	}
}

// awaitRestart returns whether an interrupted v2 stream can continue on the node where it ran. The
// device there usually still holds v2, which any other one would have to load first. If the engine
// broke the stream off, it waits for a new process.
func (s *Server) awaitRestart(ctx context.Context, u *Unit) bool {
	if u.Model != releaseV2 {
		return false
	}
	for until := time.Now().Add(restartWait); ; time.Sleep(20 * time.Millisecond) {
		back, elsewhere := s.holders(u)
		if back || elsewhere || over(ctx) || time.Now().After(until) {
			return back
		}
	}
}

// holders reports whether the release of the unit is held on the node where it ran, by a process that
// did not break the stream off, and whether another node holds it.
func (s *Server) holders(u *Unit) (back, elsewhere bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for _, r := range s.replicas {
		if r.resident != u.Model || !now.Before(r.lease) {
			continue
		}
		if r.Node != u.LastNode {
			elsewhere = true
		} else if r.pid != u.EnginePID {
			back = true
		}
	}
	return back, elsewhere
}

func latest(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
