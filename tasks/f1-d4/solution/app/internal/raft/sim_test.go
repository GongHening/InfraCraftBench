// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package raft

// Deterministic simulation of a cluster of cores: an in-memory network that
// delays, drops, reorders and partitions messages; durable logs that persist
// asynchronously and lose what was not yet durable when a node crashes;
// snapshots, log compaction and log reads from "disk"; membership changes and
// leader transfers. The checks are Raft's safety properties: one leader per
// term, every node applies the same entry at every index (hash chains), no
// committed entry is lost across crashes, and ReadIndex answers are never
// behind what was committed when the read was requested.

import (
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

type simMsg struct {
	at   int
	m    Message
	snap *simSnap // a snapshot transfer instead of a message
}

type simSnap struct {
	index, term uint64
	voters      []string
	hash        uint64
}

type persistItem struct {
	at      int
	reset   *SnapMeta
	entries []Entry
	commit  uint64
}

type simNode struct {
	id   string
	r    *Raft
	up   bool
	hard HardState
	// The durable log: entries (base, ...], base having baseTerm.
	base, baseTerm uint64
	dlog           []Entry
	commitHint     uint64
	snap           simSnap
	pending        []persistItem
	// State machine: a hash chain over applied entries.
	applied     uint64
	hash        uint64
	applyHanded uint64
}

type sim struct {
	t            *testing.T
	rng          *rand.Rand
	now          int
	ids          []string
	nodes        map[string]*simNode
	net          []simMsg
	blocked      map[[2]string]bool
	drop         float64
	minDelay     int
	maxDelay     int
	maxPersist   int
	opts         Options
	hashAt       map[uint64]uint64 // first hash seen at every applied index
	leaders      map[uint64]string // term -> leader
	reads        map[uint64]uint64 // ctx -> minimum acceptable index
	nextCtx      uint64
	nextVal      int
	stats        map[string]int
	compactEvery uint64
	fetched      map[string]int // "to/lo" of every Fetch served: how often each range was read
	idle         bool           // no client proposals or reads
}

func newSim(t *testing.T, seed uint64, n int, voters int) *sim {
	s := &sim{t: t, rng: rand.New(rand.NewPCG(seed, 99)), nodes: map[string]*simNode{}, blocked: map[[2]string]bool{},
		minDelay: 1, maxDelay: 3, maxPersist: 2, hashAt: map[uint64]uint64{}, leaders: map[uint64]string{},
		reads: map[uint64]uint64{}, stats: map[string]int{}, fetched: map[string]int{},
		compactEvery: 40}
	for i := 1; i <= n; i++ {
		s.ids = append(s.ids, fmt.Sprintf("n%d", i))
	}
	s.opts = Options{Peers: s.ids, ElectionTicks: 10, HeartbeatTicks: 2, MaxMsgBytes: 200, MaxInflight: 4,
		CacheBytes: 300, FetchBytes: 150}
	for _, id := range s.ids {
		nd := &simNode{id: id, up: true, snap: simSnap{voters: s.ids[:voters]}}
		s.nodes[id] = nd
		s.start(nd, seed)
	}
	return s
}

// start (re)creates a node's core from its durable state, like recovery.
func (s *sim) start(nd *simNode, seed uint64) {
	if nd.base > nd.snap.index {
		s.t.Fatalf("%s: durable log base %d beyond snapshot %d", nd.id, nd.base, nd.snap.index)
	}
	// Recovery rule: the durable log is kept only if it agrees with the
	// snapshot at the snapshot's index (a reset marker may be missing).
	match := nd.snap.index == 0 || (nd.base == nd.snap.index && nd.baseTerm == nd.snap.term)
	for _, e := range nd.dlog {
		if e.Index == nd.snap.index && e.Term == nd.snap.term {
			match = true
		}
	}
	var ents []Entry
	if match {
		ents = slices.Clone(nd.dlog)
	}
	first, last := nd.snap.index+1, nd.snap.index
	if len(ents) > 0 {
		first, last = ents[0].Index, max(last, ents[len(ents)-1].Index)
		if last == nd.snap.index && ents[len(ents)-1].Index < nd.snap.index {
			s.t.Fatalf("%s: log ends before the snapshot", nd.id)
		}
	}
	// The state machine restarts from the snapshot and replays committed entries.
	nd.applied, nd.hash = nd.snap.index, nd.snap.hash
	voters, confIdx := slices.Clone(nd.snap.voters), nd.snap.index
	commit := max(nd.snap.index, min(nd.commitHint, last))
	for _, e := range ents {
		if e.Index <= nd.snap.index || e.Index > commit {
			continue
		}
		s.applyOne(nd, e)
		if e.Type == EntryConfig {
			voters, _ = DecodeConfig(e.Data)
			confIdx = e.Index
		}
	}
	nd.applyHanded = nd.applied
	var terms []TermRun
	for _, e := range ents {
		if len(terms) == 0 || terms[len(terms)-1].Term != e.Term {
			terms = append(terms, TermRun{e.Index, e.Term})
		}
	}
	// The cache: everything after the applied index, plus a few before.
	tail := ents
	for len(tail) > 3 && tail[0].Index <= nd.applied {
		tail = tail[1:]
	}
	o := s.opts
	o.ID = nd.id
	o.Seed = seed + uint64(s.now)
	nd.r = New(o, Restored{Hard: nd.hard, SnapIndex: nd.snap.index, SnapTerm: nd.snap.term, First: first,
		Last: last, Terms: terms, Tail: tail, Committed: commit, Applied: nd.applied, Voters: voters,
		ConfIndex: confIdx})
	nd.pending = nil
}

func (s *sim) applyOne(nd *simNode, e Entry) {
	if e.Index != nd.applied+1 {
		s.t.Fatalf("%s: applying %d after %d", nd.id, e.Index, nd.applied)
	}
	h := fnv.New64a()
	fmt.Fprintf(h, "%d|%d|%d|%s", nd.hash, e.Term, e.Type, e.Data)
	nd.hash = h.Sum64()
	nd.applied = e.Index
	if want, ok := s.hashAt[e.Index]; ok && want != nd.hash {
		s.t.Fatalf("t=%d %s applied a different entry at %d (term %d %q)", s.now, nd.id, e.Index, e.Term, e.Data)
	}
	s.hashAt[e.Index] = nd.hash
}

func (s *sim) send(from string, m Message) {
	if m.To == from {
		s.t.Fatalf("%s sends to itself: %+v", from, m)
	}
	if s.blocked[[2]string{from, m.To}] || s.rng.Float64() < s.drop {
		s.stats["dropped"]++
		return
	}
	s.net = append(s.net, simMsg{at: s.now + s.minDelay + s.rng.IntN(s.maxDelay-s.minDelay+1), m: m})
}

// process drains a node's Ready, doing what the owner of a core does.
func (s *sim) process(nd *simNode) {
	for i := 0; i < 10; i++ {
		rd := nd.r.Ready()
		if rd.HardState != nil {
			if rd.HardState.Term < nd.hard.Term {
				s.t.Fatalf("%s: term went back", nd.id)
			}
			nd.hard = *rd.HardState // synchronous, before messages
		}
		if rd.Reset != nil || len(rd.Entries) > 0 {
			nd.pending = append(nd.pending, persistItem{at: s.now + s.rng.IntN(s.maxPersist+1), reset: rd.Reset,
				entries: rd.Entries, commit: rd.Commit})
		}
		for _, m := range rd.Messages {
			s.send(nd.id, m)
		}
		for _, to := range rd.Snapshots {
			if s.blocked[[2]string{nd.id, to}] || s.rng.Float64() < s.drop {
				nd.r.ReportSnapshot(to, false)
				continue
			}
			sn := nd.snap
			s.net = append(s.net, simMsg{at: s.now + s.maxDelay + 2, m: Message{From: nd.id, To: to, Term: nd.r.term},
				snap: &sn})
			s.stats["snapshots"]++
		}
		for _, f := range rd.Fetches {
			var ents []Entry
			size := 0
			for _, e := range nd.dlog {
				if e.Index >= f.Lo && e.Index < f.Hi && (len(ents) == 0 || size+e.size() <= f.MaxBytes) {
					if len(ents) > 0 && ents[len(ents)-1].Index+1 != e.Index {
						break
					}
					ents = append(ents, e)
					size += e.size()
				}
			}
			if len(ents) == 0 || ents[0].Index != f.Lo {
				nd.r.ReportFetch(f.To)
				continue
			}
			s.stats["fetches"]++
			s.fetched[fmt.Sprintf("%s/%d", f.To, f.Lo)]++
			s.send(nd.id, Message{Type: MsgApp, From: nd.id, To: f.To, Term: f.Term, Index: f.PrevIndex,
				LogTerm: f.PrevTerm, Commit: f.Commit, Entries: ents})
		}
		for _, rs := range rd.ReadStates {
			min, ok := s.reads[rs.Ctx]
			if !ok {
				s.t.Fatalf("%s: unknown read %d", nd.id, rs.Ctx)
			}
			delete(s.reads, rs.Ctx)
			if rs.OK {
				if rs.Index < min {
					s.t.Fatalf("t=%d %s: read index %d below %d committed before the read", s.now, nd.id, rs.Index, min)
				}
				s.stats["reads"]++
			}
		}
		if rd.Commit > nd.applyHanded {
			for _, e := range nd.r.CommittedEntries(nd.applyHanded+1, rd.Commit) {
				s.applyOne(nd, e)
			}
			nd.applyHanded = nd.applied
			nd.r.AppliedTo(nd.applied)
		}
		if rd.HardState == nil && rd.Reset == nil && len(rd.Entries) == 0 && len(rd.Messages) == 0 &&
			len(rd.Snapshots) == 0 && len(rd.Fetches) == 0 && len(rd.ReadStates) == 0 {
			return
		}
	}
}

// persist completes due persistence work.
func (s *sim) persist(nd *simNode) {
	for len(nd.pending) > 0 && nd.pending[0].at <= s.now {
		p := nd.pending[0]
		nd.pending = nd.pending[1:]
		if p.reset != nil {
			nd.dlog, nd.base, nd.baseTerm = nil, p.reset.Index, p.reset.Term
		}
		if len(p.entries) > 0 {
			f := p.entries[0].Index
			k := 0
			for k < len(nd.dlog) && nd.dlog[k].Index < f {
				k++
			}
			nd.dlog = append(nd.dlog[:k:k], p.entries...)
			last := p.entries[len(p.entries)-1]
			nd.r.StableTo(last.Index, last.Term)
		}
		nd.commitHint = max(nd.commitHint, p.commit)
	}
}

func (s *sim) maybeSnapshot(nd *simNode) {
	if nd.applied < nd.snap.index+s.compactEvery {
		return
	}
	t, ok := nd.r.Term(nd.applied)
	if !ok {
		return
	}
	nd.snap = simSnap{index: nd.applied, term: t, voters: nd.r.Voters(), hash: nd.hash}
	// The configuration as of the applied index is the committed one here,
	// because the sim applies everything committed at once.
	nd.r.Compact(nd.applied, t)
	// Keep a few entries before the snapshot in the durable log.
	keep := nd.applied - 5
	k := 0
	for k < len(nd.dlog) && nd.dlog[k].Index <= keep {
		k++
	}
	if k > 0 {
		nd.dlog = nd.dlog[k:]
		nd.base = keep
		first := keep + 1
		nd.r.SetFirstIndex(first)
	}
	s.stats["compactions"]++
}

func (s *sim) leader() *simNode {
	var best *simNode
	for _, id := range s.ids {
		nd := s.nodes[id]
		if nd.up && nd.r.state == stateLeader && (best == nil || nd.r.term > best.r.term) {
			best = nd
		}
	}
	return best
}

func (s *sim) checkLeaders() {
	for _, id := range s.ids {
		nd := s.nodes[id]
		if nd.up && nd.r.state == stateLeader {
			if l, ok := s.leaders[nd.r.term]; ok && l != id {
				s.t.Fatalf("t=%d two leaders in term %d: %s and %s", s.now, nd.r.term, l, id)
			}
			s.leaders[nd.r.term] = id
		}
	}
}

// step advances the simulation by one time unit; every 2 units is a tick.
func (s *sim) step(faults bool) {
	s.now++
	// Deliver due messages (in random order among the due ones).
	var due, later []simMsg
	for _, m := range s.net {
		if m.at <= s.now {
			due = append(due, m)
		} else {
			later = append(later, m)
		}
	}
	s.net = later
	s.rng.Shuffle(len(due), func(i, j int) { due[i], due[j] = due[j], due[i] })
	for _, dm := range due {
		nd := s.nodes[dm.m.To]
		if !nd.up {
			if from := s.nodes[dm.m.From]; dm.snap != nil && from.up && from.r.state == stateLeader {
				from.r.ReportSnapshot(nd.id, false) // the transfer fails
				s.process(from)
			}
			continue
		}
		if dm.snap != nil {
			from := s.nodes[dm.m.From]
			if dm.snap.index > nd.snap.index {
				old := nd.snap
				nd.snap = *dm.snap
				if nd.r.InstallSnapshot(SnapMeta{Index: dm.snap.index, Term: dm.snap.term, Voters: dm.snap.voters}) {
					nd.applied, nd.hash, nd.applyHanded = dm.snap.index, dm.snap.hash, dm.snap.index
					if want, ok := s.hashAt[dm.snap.index]; ok && want != dm.snap.hash {
						s.t.Fatalf("snapshot hash mismatch at %d", dm.snap.index)
					}
					nd.r.AppliedTo(nd.applied)
				} else {
					nd.snap = old
				}
			}
			if from.up && from.r.state == stateLeader {
				from.r.ReportSnapshot(nd.id, true)
				s.process(from)
			}
			s.process(nd)
			continue
		}
		nd.r.Step(dm.m)
		s.process(nd)
	}
	for _, id := range s.ids {
		nd := s.nodes[id]
		if !nd.up {
			continue
		}
		s.persist(nd)
		if s.now%2 == 0 {
			nd.r.Tick()
		}
		s.process(nd)
		s.maybeSnapshot(nd)
	}
	s.checkLeaders()
	// Client work on the current leader.
	if l := s.leader(); l != nil && !s.idle {
		if s.rng.IntN(3) == 0 {
			s.nextVal++
			if _, err := l.r.Propose([]Entry{{Data: []byte(fmt.Sprintf("v%d", s.nextVal))}}); err == nil {
				s.stats["proposals"]++
			}
		}
		if s.rng.IntN(4) == 0 {
			s.nextCtx++
			s.reads[s.nextCtx] = s.maxCommitted()
			l.r.ReadIndex(s.nextCtx)
		}
		s.process(l)
	}
	if s.rng.IntN(10) == 0 {
		// A follower read.
		nd := s.nodes[s.ids[s.rng.IntN(len(s.ids))]]
		if nd.up {
			s.nextCtx++
			s.reads[s.nextCtx] = s.maxCommitted()
			nd.r.ReadIndex(s.nextCtx)
			s.process(nd)
		}
	}
	if faults {
		s.fault()
	}
}

func (s *sim) maxCommitted() uint64 {
	m := uint64(0)
	for _, id := range s.ids {
		m = max(m, s.nodes[id].r.log.committed)
	}
	return m
}

func (s *sim) fault() {
	x := s.rng.IntN(1000)
	ids := s.ids
	switch {
	case x < 4: // crash a node
		nd := s.nodes[ids[s.rng.IntN(len(ids))]]
		if nd.up {
			nd.up = false
			nd.pending = nil // unstable work is lost
			s.stats["crashes"]++
		}
	case x < 12: // restart a crashed node
		for _, id := range ids {
			if nd := s.nodes[id]; !nd.up {
				nd.up = true
				s.start(nd, uint64(s.now))
				break
			}
		}
	case x < 16: // partition one node away (both directions or one way)
		a := ids[s.rng.IntN(len(ids))]
		oneWay := s.rng.IntN(2) == 0
		for _, b := range ids {
			if b != a {
				s.blocked[[2]string{a, b}] = true
				if !oneWay {
					s.blocked[[2]string{b, a}] = true
				}
			}
		}
		s.stats["partitions"]++
	case x < 26: // heal
		clear(s.blocked)
	case x < 30: // leader transfer
		if l := s.leader(); l != nil {
			to := l.r.voters[s.rng.IntN(len(l.r.voters))]
			_ = l.r.TransferLeader(to)
			s.process(l)
			s.stats["transfers"]++
		}
	case x < 31: // a node's volume fills up, or has room again
		nd := s.nodes[ids[s.rng.IntN(len(ids))]]
		if nd.up {
			nd.r.SetFull(!nd.r.full)
		}
	case x < 34: // membership change: keep two to four voters
		if l := s.leader(); l != nil {
			v := l.r.Voters()
			var nv []string
			if len(v) <= 3 && (len(v) < 3 || s.rng.IntN(2) == 0) {
				for _, id := range ids {
					if !slices.Contains(v, id) {
						nv = append(slices.Clone(v), id)
						break
					}
				}
			} else if len(v) > 1 {
				rm := v[s.rng.IntN(len(v))]
				for _, id := range v {
					if id != rm {
						nv = append(nv, id)
					}
				}
			}
			if nv != nil {
				if _, err := l.r.ProposeConfig(nv); err == nil {
					s.stats["confchanges"]++
				}
				s.process(l)
			}
		}
	}
}

// settle runs without faults until every live node applied the same index.
func (s *sim) settle(limit int) {
	clear(s.blocked)
	s.drop = 0
	for _, id := range s.ids {
		s.nodes[id].r.SetFull(false)
	}
	for _, id := range s.ids {
		if nd := s.nodes[id]; !nd.up {
			nd.up = true
			s.start(nd, uint64(s.now))
		}
	}
	for i := 0; i < limit; i++ {
		s.step(false)
		l := s.leader()
		if l == nil {
			continue
		}
		done := true
		for _, id := range l.r.voters {
			if nd := s.nodes[id]; nd.applied != l.applied || nd.r.log.last != l.r.log.last {
				done = false
			}
		}
		if done && i > 50 {
			return
		}
	}
	var st []string
	for _, id := range s.ids {
		nd := s.nodes[id]
		st = append(st, fmt.Sprintf("%s: state %d term %d lead %q applied %d last %d committed %d voters %v",
			id, nd.r.state, nd.r.term, nd.r.lead, nd.applied, nd.r.log.last, nd.r.log.committed, nd.r.voters))
	}
	if l := s.leader(); l != nil {
		for _, id := range s.ids {
			if pr := l.r.prs[id]; pr != nil {
				st = append(st, fmt.Sprintf("progress %s: %+v", id, *pr))
			}
		}
		st = append(st, fmt.Sprintf("leader first %d snap %d cacheFirst %d", l.r.log.first, l.r.log.snapIndex, l.r.log.cacheFirst()))
	}
	s.t.Fatalf("cluster did not settle:\n%v", strings.Join(st, "\n"))
}

func TestSimSafety(t *testing.T) {
	seeds := 40
	if testing.Short() {
		seeds = 8
	}
	if v := os.Getenv("RAFT_SIM_SEEDS"); v != "" {
		seeds, _ = strconv.Atoi(v)
	}
	for seed := uint64(1); seed <= uint64(seeds); seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			s := newSim(t, seed, 5, 3)
			s.drop = []float64{0, 0.05, 0.2}[seed%3]
			s.maxDelay = []int{2, 4, 8}[(seed/3)%3]
			s.maxPersist = []int{0, 2, 6}[(seed/9)%3]
			for i := 0; i < 6000; i++ {
				s.step(true)
			}
			s.settle(4000)
			if s.stats["proposals"] == 0 || s.stats["reads"] == 0 {
				t.Fatalf("no progress: %v", s.stats)
			}
			t.Logf("stats %v applied %d terms %d", s.stats, s.leader().applied, len(s.leaders))
		})
	}
}

// TestSimElection checks liveness without faults: a leader appears quickly
// and proposals commit everywhere.
func TestSimElection(t *testing.T) {
	s := newSim(t, 7, 5, 3)
	for i := 0; i < 200 && s.leader() == nil; i++ {
		s.step(false)
	}
	l := s.leader()
	if l == nil {
		t.Fatal("no leader after 100 ticks")
	}
	if l.id != "n1" && l.id != "n2" && l.id != "n3" {
		t.Fatalf("spare %s became leader", l.id)
	}
	for i := 0; i < 400; i++ {
		s.step(false)
	}
	s.settle(1000)
	for _, id := range []string{"n4", "n5"} {
		nd := s.nodes[id]
		if nd.r.Soft().Role != RoleSpare || nd.r.lead != s.leader().id {
			t.Fatalf("spare %s: role %d lead %q", id, nd.r.Soft().Role, nd.r.lead)
		}
		if nd.applied != 0 {
			t.Fatalf("spare %s applied %d entries", id, nd.applied)
		}
	}
}

// run steps the simulation without random faults until cond holds.
func (s *sim) run(limit int, cond func() bool) bool {
	for i := 0; i < limit; i++ {
		if cond() {
			return true
		}
		s.step(false)
	}
	return cond()
}

func (s *sim) isolate(id string, oneWay bool) {
	for _, b := range s.ids {
		if b != id {
			s.blocked[[2]string{id, b}] = true
			if !oneWay {
				s.blocked[[2]string{b, id}] = true
			}
		}
	}
}

func stableSim(t *testing.T, seed uint64) (*sim, *simNode) {
	s := newSim(t, seed, 5, 3)
	if !s.run(400, func() bool { return s.leader() != nil && s.leader().applied > 5 }) {
		t.Fatal("no leader")
	}
	return s, s.leader()
}

func TestTransferLeader(t *testing.T) {
	s, l := stableSim(t, 3)
	var to string
	for _, id := range l.r.voters {
		if id != l.id {
			to = id
		}
	}
	if err := l.r.TransferLeader(to); err != nil {
		t.Fatal(err)
	}
	s.process(l)
	if !s.run(40, func() bool { return s.nodes[to].r.state == stateLeader && l.r.lead == to }) {
		t.Fatalf("transfer to %s did not complete: leader %v", to, s.leader().id)
	}
}

func TestRemoveLeaderHandsOver(t *testing.T) {
	s, l := stableSim(t, 4)
	var rest []string
	for _, id := range l.r.voters {
		if id != l.id {
			rest = append(rest, id)
		}
	}
	if _, err := l.r.ProposeConfig(rest); err != nil {
		t.Fatal(err)
	}
	s.process(l)
	start := s.now
	if !s.run(400, func() bool { nl := s.leader(); return nl != nil && nl.id != l.id }) {
		t.Fatal("no new leader")
	}
	if s.now-start > 30 {
		t.Fatalf("new leader after %d steps; TimeoutNow should make it immediate", s.now-start)
	}
	s.run(100, func() bool { return false })
	if r := l.r.Soft().Role; r != RoleSpare {
		t.Fatalf("removed leader has role %d", r)
	}
	for _, id := range rest {
		if v := s.nodes[id].r.Voters(); !slices.Equal(v, rest) {
			t.Fatalf("%s still has voters %v", id, v)
		}
	}
}

func TestPreVoteNoDisruption(t *testing.T) {
	s, l := stableSim(t, 5)
	var f string
	for _, id := range l.r.voters {
		if id != l.id {
			f = id
		}
	}
	term := l.r.term
	s.isolate(f, false)
	s.run(300, func() bool { return false })
	if got := s.nodes[f].r.term; got != term {
		t.Fatalf("partitioned follower moved to term %d (was %d)", got, term)
	}
	clear(s.blocked)
	s.run(200, func() bool { return false })
	if s.leader().id != l.id || l.r.term != term {
		t.Fatalf("leader changed after the partition healed: %s term %d", s.leader().id, s.leader().r.term)
	}
}

func TestCheckQuorumAndReads(t *testing.T) {
	s, l := stableSim(t, 6)
	s.isolate(l.id, false)
	s.nextCtx++
	ctx := s.nextCtx
	s.reads[ctx] = s.maxCommitted()
	l.r.ReadIndex(ctx)
	s.process(l)
	if _, open := s.reads[ctx]; !open {
		t.Fatal("an isolated leader answered a read")
	}
	if !s.run(200, func() bool { return l.r.state != stateLeader }) {
		t.Fatal("isolated leader did not step down")
	}
	if _, open := s.reads[ctx]; open {
		t.Fatal("the read was not failed when the leader stepped down")
	}
	if !s.run(400, func() bool { nl := s.leader(); return nl != nil && nl.id != l.id }) {
		t.Fatal("the majority elected no leader")
	}
	// One-way: the old leader hears everybody but nobody hears it.
	clear(s.blocked)
	s.run(200, func() bool { return false })
	nl := s.leader()
	s.isolate(nl.id, true)
	if !s.run(400, func() bool { x := s.leader(); return x != nil && x.id != nl.id && nl.r.state != stateLeader }) {
		t.Fatal("no new leader after a one-way partition of the leader")
	}
}

func TestRemovedNodeLearnsLater(t *testing.T) {
	s, l := stableSim(t, 8)
	var gone string
	var rest []string
	for _, id := range l.r.voters {
		if id != l.id && gone == "" {
			gone = id
		} else {
			rest = append(rest, id)
		}
	}
	g := s.nodes[gone]
	g.up = false
	if _, err := l.r.ProposeConfig(rest); err != nil {
		t.Fatal(err)
	}
	s.process(l)
	s.run(200, func() bool { return false })
	// Let the leader forget about informing it, then bring it back.
	g.up = true
	s.start(g, 1)
	if !s.run(200, func() bool { return g.r.Soft().Role == RoleSpare }) {
		t.Fatalf("removed node still has role %d", g.r.Soft().Role)
	}
	if got := g.r.Voters(); !slices.Equal(got, rest) {
		t.Fatalf("spare reports stale voters %v, want %v", got, rest)
	}
	term := s.leader().r.term
	s.run(300, func() bool { return false })
	if s.leader().r.term != term {
		t.Fatal("the removed node disrupted the cluster")
	}
}

func TestAddMemberCatchesUpBySnapshot(t *testing.T) {
	s, l := stableSim(t, 9)
	s.compactEvery = 20
	for i := 0; i < 400; i++ {
		s.nextVal++
		l.r.Propose([]Entry{{Data: []byte(fmt.Sprintf("x%d", s.nextVal))}})
		s.step(false)
	}
	if l.r.log.first <= 1 {
		t.Fatal("the log was not compacted")
	}
	v := append(l.r.Voters(), "n4")
	if _, err := l.r.ProposeConfig(v); err != nil {
		t.Fatal(err)
	}
	s.process(l)
	n4 := s.nodes["n4"]
	if !s.run(400, func() bool { return n4.applied >= l.applied && n4.r.Soft().Role == RoleFollower }) {
		t.Fatalf("n4 did not catch up: applied %d of %d, role %d", n4.applied, l.applied, n4.r.Soft().Role)
	}
	if s.stats["snapshots"] == 0 {
		t.Fatal("no snapshot was sent")
	}
}

// TestAddMemberCatchesUpByFetch: a new member far behind a leader whose cache
// holds only the latest entries is served from the durable log, and every
// range is read once. The node confirms receipt of a Fetch's entries at once
// and again when they are durable; the second reply must not start another
// Fetch of the entries that follow, which are still on their way.
func TestAddMemberCatchesUpByFetch(t *testing.T) {
	for _, delays := range [][2]int{{1, 3}, {2, 9}} {
		s, l := stableSim(t, 12)
		s.compactEvery = 1 << 30 // no snapshot: the log has everything
		s.minDelay, s.maxDelay, s.maxPersist = delays[0], delays[1], 6
		for i := 0; i < 400; i++ {
			s.nextVal++
			l.r.Propose([]Entry{{Data: []byte(fmt.Sprintf("x%d", s.nextVal))}})
			if i%8 == 0 {
				s.step(false)
			}
		}
		s.idle = true
		s.settle(4000)
		clear(s.fetched)
		l = s.leader()
		if _, err := l.r.ProposeConfig(append(l.r.Voters(), "n4")); err != nil {
			t.Fatal(err)
		}
		s.process(l)
		n4 := s.nodes["n4"]
		if !s.run(4000, func() bool { return n4.applied >= l.applied && n4.r.Soft().Role == RoleFollower }) {
			t.Fatalf("n4 did not catch up: applied %d of %d, role %d", n4.applied, l.applied, n4.r.Soft().Role)
		}
		fetches := 0
		for k, n := range s.fetched {
			if strings.HasPrefix(k, "n4/") {
				fetches++
				if n > 1 {
					t.Errorf("delays %v: the entries from %s were fetched %d times", delays, k, n)
				}
			}
		}
		if s.stats["snapshots"] != 0 || fetches < 20 {
			t.Fatalf("n4 was not served from the log: %d fetches, %v", fetches, s.stats)
		}
	}
}
