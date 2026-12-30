// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log"
	"maps"
	"net/http"
	"os"
	"sync"
	"time"

	"infracraftbench.local/harborstone/internal/device"
)

// controller is one of three equal nodes without a disk. One of them leads: it reads the data
// nodes, diagnoses their disks, moves the leaders of the shards and sends the alerts. It brings
// every state to the other two and shows it only when one of them has it. Whichever controller is
// lost, one of the remaining two holds the latest state that anybody has seen, and they elect a
// leader only together.
type controller struct {
	*Server
	rank   int    // position in the inventory
	peers  []Node // the other two
	window time.Duration

	mu        sync.Mutex
	promised  uint64    // no state of an earlier term is accepted
	known     uint64    // the highest term that anybody has mentioned
	accepted  *state    // the latest state that this controller holds
	published *state    // the latest state that it shows
	heard     time.Time // the last sign of a leader
}

// state is what a leader needs to go on where the previous one stopped. It is not changed after it
// was stored. The next state starts as a copy.
type state struct {
	sighting
	Diagnosis diagnosis `json:"diagnosis"`
	Alerts    [][]byte  `json:"alerts"` // not accepted by the webhook yet, the oldest first
	Muted     bool      `json:"muted"`  // the current incident is not announced
}

const (
	heartbeat = 250 * time.Millisecond
	roundTrip = 300 * time.Millisecond  // for one exchange with the other controllers
	silence   = 1500 * time.Millisecond // without a leader before another one is possible
	handicap  = 500 * time.Millisecond  // more silence for each rank, so that not all try at once
	pause     = 100 * time.Millisecond  // before something is tried again
	backlog   = 64                      // alerts that wait for the webhook
)

func newController(s *Server) *controller {
	c := &controller{Server: s, window: detectorWindow(), heard: time.Now()}
	for i, n := range s.members("control") {
		if n.ID == s.Self.ID {
			c.rank = i
		} else {
			c.peers = append(c.peers, n)
		}
	}
	s.run(c.compete)
	return c
}

func detectorWindow() time.Duration {
	window, err := time.ParseDuration(os.Getenv("S1_DETECTOR_WINDOW"))
	if err != nil || window < time.Second || window > 5*time.Second {
		return 5 * time.Second
	}
	return window
}

func (c *controller) close() {}

func (c *controller) metrics() string { return "" }

// ready waits for a state from the leader. A controller that has just been started knows nothing.
func (c *controller) ready() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.published != nil
}

func (c *controller) handle(mux *http.ServeMux) {
	mux.HandleFunc("/admin/v1/nodes", c.show(func(st *state) any {
		return map[string]any{"cluster_id": st.View.Cluster, "nodes": st.View.Nodes}
	}))
	mux.HandleFunc("/admin/v1/routes", c.show(func(st *state) any { return st.View.Routes }))
	mux.HandleFunc("/internal/view", c.show(func(st *state) any { return st.sighting }))
	mux.HandleFunc("/internal/control/claim", func(w http.ResponseWriter, r *http.Request) {
		var q claim
		if decode(w, r, &q) {
			reply(w, http.StatusOK, c.vote(q))
		}
	})
	mux.HandleFunc("/internal/control/state", func(w http.ResponseWriter, r *http.Request) {
		var st state
		if decode(w, r, &st) {
			reply(w, http.StatusOK, c.accept(&st))
		}
	})
}

func (c *controller) show(part func(*state) any) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		c.mu.Lock()
		st := c.published
		c.mu.Unlock()
		if st == nil {
			reply(w, http.StatusServiceUnavailable, fail("UNAVAILABLE", true, true))
			return
		}
		reply(w, http.StatusOK, part(st))
	}
}

// claim asks for the leadership in a term.
type claim struct {
	Term  uint64 `json:"term"`
	Blank bool   `json:"blank"` // the candidate has no state
}

// ballot is the answer to a claim and to a state.
type ballot struct {
	Granted bool   `json:"granted"`
	Term    uint64 `json:"term"`            // the highest term that is known
	State   *state `json:"state,omitempty"` // the latest state, for a new leader
}

// vote grants a claim unless there was a sign of a leader a moment ago. When all controllers have
// just started, there is no leader to wait for.
func (c *controller) vote(q claim) ballot {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.known = max(c.known, q.Term)
	quiet := time.Since(c.heard) >= silence || q.Blank && c.accepted == nil
	if q.Term <= c.promised || !quiet {
		return ballot{Term: c.known}
	}
	c.promised, c.heard = q.Term, time.Now()
	return ballot{Granted: true, Term: c.known, State: c.accepted}
}

// accept takes a state from the leader.
func (c *controller) accept(st *state) ballot {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.known = max(c.known, st.Term)
	if st.Term < c.promised || c.accepted != nil && c.accepted.newer(st.sighting) {
		return ballot{Term: c.known}
	}
	c.promised, c.accepted, c.published, c.heard = st.Term, st, st, time.Now()
	return ballot{Granted: true, Term: c.known}
}

// poll sends the same request to the other controllers. One answer is enough to go on, because
// the other controller can be down.
func (c *controller) poll(ctx context.Context, path string, input any) map[string]ballot {
	ctx, cancel := context.WithTimeout(ctx, roundTrip)
	defer cancel()
	return gather(ctx, c.peers, func(ctx context.Context, peer Node) (ballot, error) {
		var b ballot
		err := c.call(ctx, peer.URL+path, input, &b)
		return b, err
	}, func(found map[string]ballot) bool { return len(found) > 0 })
}

// compete takes the lead whenever nobody else has it.
func (c *controller) compete(ctx context.Context) {
	for sleep(ctx, pause) {
		if st := c.campaign(ctx); st != nil {
			log.Printf("leading in term %d", st.Term)
			c.lead(ctx, st)
			log.Printf("no longer leading in term %d", st.Term)
		}
	}
}

// campaign returns the first state of a new term if this controller may lead.
func (c *controller) campaign(ctx context.Context) *state {
	c.mu.Lock()
	own := c.accepted
	waited := time.Since(c.heard) >= silence+time.Duration(c.rank)*handicap
	term := max(c.promised, c.known) + 1
	c.mu.Unlock()
	if !waited && (own != nil || c.rank > 0) {
		return nil // the first controller need not wait when it has just started
	}
	// Each controller has terms of its own, so that two candidates never claim the same one.
	for term%uint64(len(c.peers)+1) != uint64(c.rank) {
		term++
	}
	ballots := c.poll(ctx, "/internal/control/claim", claim{Term: term, Blank: own == nil})
	latest, elected := own, len(ballots) > 0
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, b := range ballots {
		c.known = max(c.known, b.Term)
		// A controller that has just been started has forgotten what it showed. If one of these two has
		// a state and the other has none, the third one can hold a later state and must answer, too.
		elected = elected && b.Granted && (len(ballots) == len(c.peers) || (b.State == nil) == (own == nil))
		if b.State != nil && (latest == nil || b.State.newer(latest.sighting)) {
			latest = b.State
		}
	}
	if !elected || c.promised >= term || c.accepted != own {
		return nil
	}
	c.promised, c.heard = term, time.Now()
	if latest == nil {
		latest = c.firstState()
	}
	next := latest.successor()
	next.Term = term
	return next
}

func (c *controller) firstState() *state {
	st := &state{
		sighting:  sighting{Origin: randomName(), View: c.firstView()},
		Diagnosis: diagnosis{Missed: map[string]int{}, Slow: map[string]int{}},
	}
	for _, n := range st.View.Nodes {
		st.Diagnosis.Missed[n.ID] = lostReadings
	}
	return st
}

// successor returns a copy that can become the next state.
func (st *state) successor() *state {
	raw, _ := json.Marshal(st)
	next := &state{}
	_ = json.Unmarshal(raw, next)
	next.Seq++
	return next
}

// lead goes on from a state until another controller leads or the node stops. Each turn of the
// loop stores the current state, which is also the heartbeat.
func (c *controller) lead(ctx context.Context, st *state) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	readings := make(chan reading, 1)
	delivered := make(chan struct{}, 1)
	delivering := false
	previous := map[string][3]device.Sample{}
	beat := time.NewTicker(heartbeat)
	defer beat.Stop()
	due := time.NewTimer(0)
	defer due.Stop()
	for c.store(ctx, st) {
		if !delivering && len(st.Alerts) > 0 {
			delivering = true
			go func(alert []byte) {
				if c.deliver(ctx, alert) {
					delivered <- struct{}{}
				}
			}(st.Alerts[0])
		}
		select {
		case <-ctx.Done():
			return
		case <-beat.C:
		case <-due.C:
			go func() { readings <- c.read(ctx) }()
		case now := <-readings:
			st = c.observe(st, previous, now.samples)
			next := c.window
			if st.View.covers(st.View.reachable) {
				maps.Copy(previous, now.samples)
			} else {
				// Some shards wait for a second replica. Look for it more often. Such short windows
				// say nothing about the disks.
				clear(previous)
				next = pause
			}
			due.Reset(time.Until(now.began.Add(next)))
		case <-delivered:
			delivering = false
			st = st.successor()
			st.Alerts = st.Alerts[1:]
		}
	}
}

// store brings a state to the other controllers and shows it when one of them has it. It tries
// again while none of them answers, and returns false when another controller may lead.
func (c *controller) store(ctx context.Context, st *state) bool {
	for {
		c.mu.Lock()
		if c.promised > st.Term {
			c.mu.Unlock()
			return false
		}
		c.accepted = st
		c.mu.Unlock()
		ballots := c.poll(ctx, "/internal/control/state", st)
		c.mu.Lock()
		stored := len(ballots) > 0
		for _, b := range ballots {
			c.known = max(c.known, b.Term)
			stored = stored && b.Granted
		}
		// This controller has accepted a state of another leader, or a peer has.
		lost := c.accepted != st || len(ballots) > 0 && !stored
		if stored && !lost {
			c.published, c.heard = st, time.Now()
		}
		c.mu.Unlock()
		if stored || lost {
			return !lost
		}
		if !sleep(ctx, pause) {
			return false
		}
	}
}

type reading struct {
	began   time.Time
	samples map[string][3]device.Sample
}

// read collects the device counters of all data nodes that answer.
func (c *controller) read(ctx context.Context) reading {
	ctx, cancel := context.WithTimeout(ctx, c.window*3/4)
	defer cancel()
	began := time.Now()
	return reading{began, gather(ctx, c.members("data"), func(ctx context.Context, n Node) ([3]device.Sample, error) {
		var samples [3]device.Sample
		err := c.call(ctx, n.URL+"/internal/device", nil, &samples)
		return samples, err
	}, everyone[[3]device.Sample])}
}

// observe derives the next state from a reading and the samples before it.
func (c *controller) observe(st *state, previous, samples map[string][3]device.Sample) *state {
	next := st.successor()
	window := map[string]latency{}
	for id, sample := range samples {
		if old, ok := previous[id]; ok {
			window[id] = between(old, sample)
		}
	}
	answered := func(id string) bool { _, ok := samples[id]; return ok }
	event := next.Diagnosis.advance(c.members("data"), answered, window)
	next.Diagnosis.apply(&next.View)
	if event != nil {
		log.Printf("disk of %s: %s, p99 %.3f s", event.Node, event.State, event.Seconds)
		c.announce(next, event)
	}
	return next
}

// announce queues the alert for a change. While the webhook refuses everything, the queue takes no
// new incidents. A resolution follows only an alert that was queued.
func (c *controller) announce(st *state, event *change) {
	if event.State == "firing" {
		st.Muted = c.Config.AlertURL == "" || len(st.Alerts) >= backlog
	}
	if st.Muted {
		return
	}
	alert, _ := json.Marshal(map[string]any{
		"schema": "s1-alert-v1", "event_id": randomName(), "cluster_id": c.Config.ClusterID,
		"node": event.Node, "device": c.node(event.Node).Device, "event": "node_slow",
		"state": event.State, "reason": "disk_latency", "observed_p99_seconds": event.Seconds,
	})
	st.Alerts = append(st.Alerts, alert)
}

// deliver posts an alert until the webhook accepts it. The bytes are the same each time.
func (c *controller) deliver(ctx context.Context, alert []byte) bool {
	for {
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err := c.post(attempt, c.Config.AlertURL, alert)
		cancel()
		if err == nil {
			return true
		}
		if !sleep(ctx, time.Second) {
			return false
		}
	}
}

func randomName() string {
	name := make([]byte, 16)
	_, _ = rand.Read(name)
	return hex.EncodeToString(name)
}
