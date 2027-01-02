// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package raft is the consensus core of the replicated reference server
// (F1-D4): leader election with pre-vote and check-quorum, log replication
// with batching and pipelining, single-server membership changes, ReadIndex
// reads and leader transfer, after the Raft paper and Ongaro's thesis.
//
// The core does no I/O and reads no clock. Its owner calls Tick at a fixed
// interval of the monotonic clock, feeds it messages, proposals and the
// completion of its own I/O, and after every call collects the work produced
// with Ready: hard state to make durable before any message is sent, entries
// to append to the durable log, messages to send, snapshots to send and log
// reads to perform. A node acknowledges entries (and the leader counts its
// own log toward a majority) only after the owner reported them durable with
// StableTo, so "committed" means durable on a majority.
//
// Every node of the inventory runs a core. Voters are the members of the
// latest committed configuration; the other nodes (spares) receive the
// leader's heartbeats, so they know the leader, but never campaign.
package raft

import (
	"maps"
	"math"
	"math/rand/v2"
	"slices"
)

type stateType uint8

const (
	stateFollower stateType = iota
	statePreCandidate
	stateCandidate
	stateLeader
)

type campaignType uint8

const (
	campaignPre campaignType = iota
	campaignElection
	campaignTransfer
)

// Options configure a core.
type Options struct {
	ID             string
	Peers          []string // every node of the inventory, including ID
	ElectionTicks  int      // election timeout, randomized in [ElectionTicks, 2*ElectionTicks)
	HeartbeatTicks int
	MaxMsgBytes    int // entries per MsgApp
	MaxInflight    int // MsgApp in flight per follower
	CacheBytes     int // cached log entries kept beyond those still needed
	FetchBytes     int // entries per Fetch
	Seed           uint64
}

// Restored is the durable state the owner recovered at start.
type Restored struct {
	Hard      HardState
	SnapIndex uint64
	SnapTerm  uint64
	First     uint64    // first entry of the durable log (Last+1 when it is empty)
	Last      uint64    // last entry of the durable log
	Terms     []TermRun // terms of [First, Last]
	Tail      []Entry   // the last entries, at least every entry after Applied
	Committed uint64
	Applied   uint64
	Voters    []string // configuration as of Applied
	ConfIndex uint64
}

type readReq struct {
	ctx   uint64
	from  string // None: a local request
	index uint64
	round uint64
}

// Raft is the consensus state machine of one node. It is not safe for
// concurrent use.
type Raft struct {
	opts Options
	id   string
	rng  *rand.Rand

	term      uint64
	vote      string
	state     stateType
	lead      string
	removed   []string // leader's committed voters if this node missed its removal
	removedAt uint64   // index of that configuration, even if an older snapshot arrives later

	log         raftLog
	voters      []string
	confIndex   uint64
	pendingConf uint64 // leader: no new configuration change until this index is committed

	ticks             uint64 // leader: ticks since it became leader
	electionElapsed   int
	heartbeatElapsed  int
	randomizedTimeout int

	votes      map[string]bool
	prs        map[string]*progress
	transferee string
	matchHint  uint64 // follower: highest index known to match the current leader's log
	full       bool   // this node cannot persist new entries

	readRound     uint64 // last ReadIndex round sent
	readConfirmed uint64 // last round a majority acknowledged
	reads         []readReq
	readsWait     []readReq         // waiting for the leader's first commit in its term
	fwdReads      map[uint64]string // follower: forwarded requests, by context, to their leader

	msgs       []Message
	hsDirty    bool
	reset      *SnapMeta
	snapshots  []string
	fetches    []Fetch
	readStates []ReadState
}

// New creates a core from recovered state; it starts as a follower.
func New(opts Options, st Restored) *Raft {
	opts.Peers = normalize(opts.Peers)
	r := &Raft{
		opts:     opts,
		id:       opts.ID,
		rng:      rand.New(rand.NewPCG(opts.Seed, uint64(len(opts.ID))*7919+1)),
		term:     st.Hard.Term,
		vote:     st.Hard.Vote,
		voters:   normalize(st.Voters),
		fwdReads: map[uint64]string{},
	}
	r.confIndex = st.ConfIndex
	r.log = raftLog{
		snapIndex: st.SnapIndex, snapTerm: st.SnapTerm,
		first: st.First, last: st.Last,
		runs:      slices.Clone(st.Terms),
		ents:      slices.Clone(st.Tail),
		committed: st.Committed, applied: st.Applied, stable: st.Last, handed: st.Last,
		budget: opts.CacheBytes,
	}
	for i := range r.log.ents {
		r.log.cacheBytes += r.log.ents[i].size()
	}
	r.becomeFollower(r.term, None)
	return r
}

// ---------------------------------------------------------------- queries

func (r *Raft) isVoter(id string) bool {
	_, ok := slices.BinarySearch(r.voters, id)
	return ok
}

// promotable reports whether this node may campaign.
func (r *Raft) promotable() bool { return r.isVoter(r.id) && r.removed == nil }

// Soft returns the node's current view.
func (r *Raft) Soft() SoftState {
	s := SoftState{Lead: r.lead, Term: r.term, Voter: r.promotable()}
	switch {
	case r.state == stateLeader:
		s.Role = RoleLeader
	case !s.Voter:
		s.Role = RoleSpare
	case r.state == stateFollower:
		s.Role = RoleFollower
	default:
		s.Role = RoleCandidate
	}
	return s
}

func (r *Raft) Voters() []string {
	if r.removed != nil {
		return slices.Clone(r.removed)
	}
	return slices.Clone(r.voters)
}

func (r *Raft) ConfIndex() uint64            { return r.confIndex }
func (r *Raft) Committed() uint64            { return r.log.committed }
func (r *Raft) LastIndex() uint64            { return r.log.last }
func (r *Raft) FirstIndex() uint64           { return r.log.first }
func (r *Raft) SnapIndex() uint64            { return r.log.snapIndex }
func (r *Raft) Transferee() string           { return r.transferee }
func (r *Raft) HardState() HardState         { return HardState{Term: r.term, Vote: r.vote} }
func (r *Raft) Term(i uint64) (uint64, bool) { return r.log.term(i) }

// ConfigBusy reports whether a configuration change or a leader transfer is
// in progress (the leader accepts no other until it is done).
func (r *Raft) ConfigBusy() bool {
	return r.transferee != None || r.pendingConf > r.log.committed
}

// Lag returns, on the leader, for every other voter the number of entries
// it has not acknowledged yet.
func (r *Raft) Lag() map[string]uint64 {
	if r.state != stateLeader {
		return nil
	}
	out := map[string]uint64{}
	for id, pr := range r.prs {
		if pr.voter {
			out[id] = r.log.last - min(pr.match, r.log.last)
		}
	}
	return out
}

// CanPersist reports whether a majority of the voters, this leader included,
// can make new entries durable (none reported a full data volume).
func (r *Raft) CanPersist() bool {
	n := 0
	for _, id := range r.voters {
		if id == r.id {
			if !r.full {
				n++
			}
		} else if pr := r.prs[id]; pr != nil && !pr.full {
			n++
		}
	}
	return n >= len(r.voters)/2+1
}

// LogBacklogBytes reports how far the cached log exceeds its recent-entry
// budget. The excess includes entries still needed for durability or apply.
func (r *Raft) LogBacklogBytes() int { return max(0, r.log.cacheBytes-r.log.budget) }

// AnyPending checks only the uncommitted suffix, always resident in
// the cache. The callback must not modify the entry or call back into Raft.
func (r *Raft) AnyPending(match func(Entry) bool) bool {
	for i := r.log.last; i > r.log.committed; i-- {
		if match(*r.log.entry(i)) {
			return true
		}
	}
	return false
}

// CommittedEntries returns entries [lo, hi] for the state machine.
func (r *Raft) CommittedEntries(lo, hi uint64) []Entry {
	if hi > r.log.committed {
		hi = r.log.committed
	}
	if lo > hi {
		return nil
	}
	return r.log.slice(lo, hi+1, math.MaxInt)
}

// ---------------------------------------------------------------- owner input

// Tick advances the logical clock by one tick.
func (r *Raft) Tick() {
	if r.state == stateLeader {
		r.tickLeader()
	} else {
		r.electionElapsed++
		if r.promotable() && r.electionElapsed >= r.randomizedTimeout {
			r.electionElapsed = 0
			r.campaign(campaignPre)
		}
	}
}

func (r *Raft) tickLeader() {
	r.ticks++
	r.heartbeatElapsed++
	r.electionElapsed++
	if !r.quorumActive() {
		// Check-quorum: no word from a majority for an election timeout. Step
		// down, and let the most up-to-date voter campaign at once in case
		// only this node's side of the network is broken.
		if best := r.bestVoter(); best != None {
			r.send(Message{Type: MsgTimeoutNow, To: best})
		}
		r.becomeFollower(r.term, None)
		return
	}
	if r.electionElapsed >= r.opts.ElectionTicks {
		r.electionElapsed = 0
		r.transferee = None // a transfer that has not completed within an election timeout is aborted
	}
	for _, id := range r.opts.Peers {
		pr := r.prs[id]
		if pr == nil {
			continue
		}
		if pr.fetching {
			if pr.fetchAge++; pr.fetchAge > r.opts.ElectionTicks {
				pr.fetching = false // the read or its message was lost: try again
			}
		}
	}
	if r.heartbeatElapsed >= r.opts.HeartbeatTicks {
		r.heartbeatElapsed = 0
		if n := len(r.reads); n > 0 && r.reads[n-1].round > r.readRound {
			r.readRound++
		}
		r.bcastHeartbeat()
	}
}

// Campaign starts an election now, as if the election timeout had passed
// (pre-vote first).
func (r *Raft) Campaign() {
	if r.state != stateLeader {
		r.campaign(campaignPre)
	}
}

// Propose appends entries on the leader and returns the index of the first.
func (r *Raft) Propose(ents []Entry) (uint64, error) {
	if r.state != stateLeader {
		return 0, ErrNotLeader
	}
	if r.transferee != None {
		return 0, ErrTransferring
	}
	return r.appendEntries(ents), nil
}

func (r *Raft) appendEntries(ents []Entry) uint64 {
	first := r.log.last + 1
	for i := range ents {
		ents[i].Index = first + uint64(i)
		ents[i].Term = r.term
	}
	r.log.append(ents...)
	r.bcastAppend(false)
	return first
}

// ProposeConfig proposes a new voter set that adds or removes exactly one
// voter. It returns the index of the configuration entry.
func (r *Raft) ProposeConfig(voters []string) (uint64, error) {
	if r.state != stateLeader {
		return 0, ErrNotLeader
	}
	if r.transferee != None {
		return 0, ErrTransferring
	}
	if r.pendingConf > r.log.committed || !r.committedInTerm() {
		return 0, ErrBusy
	}
	v := normalize(voters)
	if len(v) == 0 || !singleChange(r.voters, v) {
		return 0, ErrInvalid
	}
	idx := r.appendEntries([]Entry{{Type: EntryConfig, Data: EncodeConfig(v)}})
	r.pendingConf = idx
	return idx, nil
}

func singleChange(old, cur []string) bool {
	diff := 0
	for _, n := range old {
		if _, ok := slices.BinarySearch(cur, n); !ok {
			diff++
		}
	}
	for _, n := range cur {
		if _, ok := slices.BinarySearch(old, n); !ok {
			diff++
		}
	}
	return diff == 1
}

// TransferLeader starts moving leadership to a voter (Raft thesis 3.10).
func (r *Raft) TransferLeader(to string) error {
	if r.state != stateLeader {
		return ErrNotLeader
	}
	if to == r.id {
		return nil
	}
	if !r.isVoter(to) {
		return ErrNotMember
	}
	if r.transferee != None {
		if r.transferee == to {
			return nil
		}
		return ErrTransferring
	}
	r.transferee = to
	r.electionElapsed = 0
	if pr := r.prs[to]; pr != nil && pr.match == r.log.last {
		r.send(Message{Type: MsgTimeoutNow, To: to})
	} else {
		r.sendAppend(to, true)
	}
	return nil
}

// ReadIndex asks for a read index under request id ctx. The answer comes as
// a ReadState: on the leader after a heartbeat round that started after this
// call confirmed its leadership; on a follower from its leader.
func (r *Raft) ReadIndex(ctx uint64) {
	switch {
	case r.state == stateLeader:
		r.leaderRead(readReq{ctx: ctx})
	case r.state == stateFollower && r.lead != None:
		r.fwdReads[ctx] = r.lead
		r.send(Message{Type: MsgReadIndex, To: r.lead, Context: ctx})
	default:
		r.readStates = append(r.readStates, ReadState{Ctx: ctx})
	}
}

// StableTo reports that the durable log holds every entry through index i,
// whose term is t.
func (r *Raft) StableTo(i, t uint64) {
	if i <= r.log.stable || i > r.log.last || !r.log.matchTerm(i, t) {
		return
	}
	r.log.stable = i
	if r.state == stateLeader {
		if r.maybeCommit() {
			r.bcastAppend(true)
		}
	} else if r.lead != None && r.matchHint > 0 {
		r.send(Message{Type: MsgAppResp, To: r.lead, Index: min(r.log.stable, r.matchHint), Hint: r.matchHint,
			Full: r.full})
	}
}

// AppliedTo reports that the state machine applied every entry through i.
func (r *Raft) AppliedTo(i uint64) {
	if i > r.log.applied {
		r.log.applied = i
	}
	r.log.evict()
}

// SetFull tells the core whether this node can persist new entries.
func (r *Raft) SetFull(full bool) { r.full = full }

// Compact records a durable local snapshot through index (term).
func (r *Raft) Compact(index, term uint64) {
	if index > r.log.snapIndex {
		r.log.snapIndex, r.log.snapTerm = index, term
	}
}

// SetFirstIndex tells the core that the durable log starts at first now.
func (r *Raft) SetFirstIndex(first uint64) { r.log.compactTo(first) }

// InstallSnapshot replaces the log of a follower with a snapshot received
// from the leader, already durable. It reports false when the snapshot is
// not needed: the node is not a follower (a transfer can outlive a term),
// the snapshot is not newer than the committed log, or the log already holds
// the snapshot's last entry — then the entries are committed and the log is
// kept, since they may have been acknowledged.
func (r *Raft) InstallSnapshot(meta SnapMeta) bool {
	if r.state != stateFollower || meta.Index <= r.log.committed {
		return false
	}
	if r.log.matchTerm(meta.Index, meta.Term) {
		r.commitTo(meta.Index)
		return false
	}
	r.log.restore(meta.Index, meta.Term)
	r.setVoters(normalize(meta.Voters), meta.Index)
	r.reset = &SnapMeta{Index: meta.Index, Term: meta.Term, Voters: slices.Clone(r.voters)}
	if r.lead != None {
		r.matchHint = meta.Index
		r.send(Message{Type: MsgAppResp, To: r.lead, Index: meta.Index, Hint: meta.Index})
	}
	return true
}

// ReportSnapshot reports the end of sending a snapshot to a node.
func (r *Raft) ReportSnapshot(to string, ok bool) {
	pr := r.prs[to]
	if r.state != stateLeader || pr == nil || pr.state != stateSnapshot {
		return
	}
	if !ok {
		pr.snapIndex = 0
	}
	pr.becomeProbe()
	pr.probeSent = true // wait for the node's reply or the next heartbeat
}

// ReportFetch reports that a Fetch could not be served.
func (r *Raft) ReportFetch(to string) {
	if pr := r.prs[to]; r.state == stateLeader && pr != nil && pr.fetching {
		pr.fetching = false
		pr.becomeProbe()
		pr.probeSent = true
	}
}

// Ready returns the work produced since the last call.
func (r *Raft) Ready() Ready {
	var rd Ready
	if r.hsDirty {
		rd.HardState = &HardState{Term: r.term, Vote: r.vote}
		r.hsDirty = false
	}
	rd.Reset, r.reset = r.reset, nil
	if r.log.handed < r.log.last {
		rd.Entries = r.log.slice(r.log.handed+1, r.log.last+1, math.MaxInt)
		r.log.handed = r.log.last
	}
	rd.Commit = r.log.committed
	rd.Messages, r.msgs = r.msgs, nil
	rd.Snapshots, r.snapshots = r.snapshots, nil
	rd.Fetches, r.fetches = r.fetches, nil
	rd.ReadStates, r.readStates = r.readStates, nil
	return rd
}

// ---------------------------------------------------------------- roles

func (r *Raft) resetTimeout() {
	r.randomizedTimeout = r.opts.ElectionTicks + r.rng.IntN(r.opts.ElectionTicks)
}

func (r *Raft) becomeFollower(term uint64, lead string) {
	if r.state == stateLeader {
		r.failLeaderReads()
	}
	if term > r.term {
		r.term, r.vote, r.hsDirty = term, None, true
	}
	if lead != r.lead || r.state != stateFollower {
		r.matchHint = 0
		ctxs := slices.Sorted(maps.Keys(r.fwdReads))
		for _, ctx := range ctxs {
			r.readStates = append(r.readStates, ReadState{Ctx: ctx})
		}
		clear(r.fwdReads)
	}
	r.state, r.lead = stateFollower, lead
	r.electionElapsed = 0
	r.resetTimeout()
	r.transferee, r.prs, r.votes = None, nil, nil
}

func (r *Raft) becomePreCandidate() {
	r.becomeFollower(r.term, None)
	r.state = statePreCandidate
	r.votes = map[string]bool{}
}

func (r *Raft) becomeCandidate() {
	r.becomeFollower(r.term+1, None)
	r.state = stateCandidate
	r.vote, r.hsDirty = r.id, true
	r.votes = map[string]bool{}
}

func (r *Raft) becomeLeader() {
	r.state, r.lead, r.transferee = stateLeader, r.id, None
	r.electionElapsed, r.heartbeatElapsed = 0, 0
	r.prs = map[string]*progress{}
	for _, id := range r.opts.Peers {
		if id != r.id {
			r.prs[id] = &progress{voter: r.isVoter(id), next: r.log.last + 1, heard: r.ticks}
		}
	}
	r.pendingConf = r.log.last // the log may hold an uncommitted configuration change
	r.readRound, r.readConfirmed, r.reads, r.readsWait = 0, 0, nil, nil
	r.appendEntries([]Entry{{Type: EntryNoop}})
}

func (r *Raft) campaign(t campaignType) {
	if !r.promotable() {
		return
	}
	var term uint64
	typ := MsgVote
	if t == campaignPre {
		r.becomePreCandidate()
		typ, term = MsgPreVote, r.term+1
	} else {
		r.becomeCandidate()
		term = r.term
	}
	if r.poll(r.id, true) {
		if t == campaignPre {
			r.campaign(campaignElection)
		} else {
			r.becomeLeader()
		}
		return
	}
	ctx := uint64(0)
	if t == campaignTransfer {
		ctx = ctxTransfer
	}
	for _, id := range r.voters {
		if id != r.id {
			r.send(Message{Type: typ, To: id, Term: term, Index: r.log.last, LogTerm: r.log.lastTerm(), Context: ctx})
		}
	}
}

// poll records a vote and reports whether the election is won; a lost
// election makes the node a follower.
func (r *Raft) poll(id string, granted bool) bool {
	if !r.isVoter(id) {
		return false
	}
	if _, ok := r.votes[id]; !ok {
		r.votes[id] = granted
	}
	yes, no := 0, 0
	for _, v := range r.votes {
		if v {
			yes++
		} else {
			no++
		}
	}
	q := len(r.voters)/2 + 1
	if yes >= q {
		return true
	}
	if no > len(r.voters)-q {
		r.becomeFollower(r.term, None)
	}
	return false
}

// quorumActive reports whether a majority of the voters (this leader
// included) was heard from within the last election timeout.
func (r *Raft) quorumActive() bool {
	n := 0
	for _, id := range r.voters {
		if pr := r.prs[id]; id == r.id || (pr != nil && r.ticks-pr.heard < uint64(r.opts.ElectionTicks)) {
			n++
		}
	}
	return n >= len(r.voters)/2+1
}

// bestVoter returns the other voter with the most entries acknowledged.
func (r *Raft) bestVoter() string {
	best, bm := None, uint64(0)
	for _, id := range r.voters {
		if pr := r.prs[id]; id != r.id && pr != nil && (best == None || pr.match > bm) {
			best, bm = id, pr.match
		}
	}
	return best
}

func (r *Raft) committedInTerm() bool {
	t, _ := r.log.term(r.log.committed)
	return t == r.term
}

// ---------------------------------------------------------------- messages

func (r *Raft) send(m Message) {
	m.From = r.id
	switch m.Type {
	case MsgPreVote, MsgVote, MsgPreVoteResp, MsgVoteResp:
	default:
		m.Term = r.term
	}
	r.msgs = append(r.msgs, m)
}

// Step processes one message from another node.
func (r *Raft) Step(m Message) {
	switch {
	case m.Term > r.term:
		if m.Type == MsgVote || m.Type == MsgPreVote {
			// A node that heard from a live leader recently ignores campaigns,
			// which could only disrupt it (the leader itself always does). Half
			// the election timeout: followers whose last heartbeats differ a
			// little must not stall an election after the leader is gone.
			inLease := r.lead != None && (r.state == stateLeader || r.electionElapsed < r.opts.ElectionTicks/2)
			if inLease && m.Context != ctxTransfer {
				return
			}
		}
		switch {
		case m.Type == MsgPreVote:
		case m.Type == MsgPreVoteResp && !m.Reject:
		case m.Type == MsgApp || m.Type == MsgHeartbeat:
			r.becomeFollower(m.Term, m.From)
		default:
			r.becomeFollower(m.Term, None)
		}
	case m.Term < r.term:
		switch m.Type {
		case MsgApp, MsgHeartbeat:
			r.send(Message{Type: MsgAppResp, To: m.From}) // our term makes a stale leader step down
		case MsgPreVote:
			r.send(Message{Type: MsgPreVoteResp, To: m.From, Term: r.term, Reject: true})
		}
		return
	}

	switch m.Type {
	case MsgPreVote, MsgVote:
		r.handleVote(m)
		return
	}
	switch r.state {
	case stateLeader:
		r.stepLeader(m)
	case statePreCandidate, stateCandidate:
		r.stepCandidate(m)
	default:
		r.stepFollower(m)
	}
}

func (r *Raft) handleVote(m Message) {
	resp := MsgVoteResp
	if m.Type == MsgPreVote {
		resp = MsgPreVoteResp
	}
	canVote := r.vote == m.From || (r.vote == None && r.lead == None) || (m.Type == MsgPreVote && m.Term > r.term)
	if canVote && r.log.isUpToDate(m.Index, m.LogTerm) {
		r.send(Message{Type: resp, To: m.From, Term: m.Term})
		if m.Type == MsgVote {
			r.electionElapsed = 0
			r.vote, r.hsDirty = m.From, true
		}
		return
	}
	r.send(Message{Type: resp, To: m.From, Term: r.term, Reject: true})
}

func (r *Raft) stepFollower(m Message) {
	switch m.Type {
	case MsgApp:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleAppend(m)
	case MsgHeartbeat:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleHeartbeat(m)
	case MsgTimeoutNow:
		r.campaign(campaignTransfer)
	case MsgReadIndexResp:
		if _, ok := r.fwdReads[m.Context]; ok {
			delete(r.fwdReads, m.Context)
			r.readStates = append(r.readStates, ReadState{Ctx: m.Context, Index: m.Index, OK: !m.Reject})
		}
	case MsgReadIndex:
		r.send(Message{Type: MsgReadIndexResp, To: m.From, Context: m.Context, Reject: true})
	}
}

func (r *Raft) stepCandidate(m Message) {
	want := MsgVoteResp
	if r.state == statePreCandidate {
		want = MsgPreVoteResp
	}
	switch m.Type {
	case MsgApp:
		r.becomeFollower(m.Term, m.From)
		r.handleAppend(m)
	case MsgHeartbeat:
		r.becomeFollower(m.Term, m.From)
		r.handleHeartbeat(m)
	case want:
		if r.poll(m.From, !m.Reject) {
			if r.state == statePreCandidate {
				r.campaign(campaignElection)
			} else {
				r.becomeLeader()
			}
		}
	case MsgReadIndex:
		r.send(Message{Type: MsgReadIndexResp, To: m.From, Context: m.Context, Reject: true})
	}
}

func (r *Raft) handleAppend(m Message) {
	if r.full && len(m.Entries) > 0 {
		r.send(Message{Type: MsgAppResp, To: m.From, Index: min(r.log.stable, r.matchHint), Hint: r.matchHint,
			Full: true})
		return
	}
	if m.Index < r.log.committed {
		r.matchHint = max(r.matchHint, r.log.committed)
		r.send(Message{Type: MsgAppResp, To: m.From, Index: min(r.log.committed, r.log.stable),
			Hint: r.log.committed, Full: r.full})
		return
	}
	old := r.log.committed
	if lastNew, ok := r.log.maybeAppend(m.Index, m.LogTerm, m.Commit, m.Entries); ok {
		r.afterCommit(old)
		r.matchHint = lastNew
		r.send(Message{Type: MsgAppResp, To: m.From, Index: min(lastNew, r.log.stable), Hint: lastNew, Full: r.full})
		return
	}
	hint := r.log.findConflictByTerm(min(m.Index, r.log.last), m.LogTerm)
	ht, _ := r.log.term(hint)
	r.send(Message{Type: MsgAppResp, To: m.From, Index: m.Index, Reject: true, Hint: hint, LogTerm: ht,
		Full: r.full})
}

func (r *Raft) handleHeartbeat(m Message) {
	r.commitTo(min(m.Commit, r.log.last))
	if m.Reject && m.Index >= max(r.confIndex, r.removedAt) && len(m.Entries) == 1 {
		// A stale voter can learn its removal without receiving user
		// data. Keep this status view separate from the local Raft log.
		if voters, err := DecodeConfig(m.Entries[0].Data); err == nil && !slices.Contains(voters, r.id) {
			r.removed, r.removedAt = voters, m.Index
		}
	}
	thinksVoter := uint64(0)
	if r.promotable() {
		thinksVoter = 1
	}
	r.send(Message{Type: MsgHeartbeatResp, To: m.From, Context: m.Context, Hint: thinksVoter, Full: r.full})
}

func (r *Raft) stepLeader(m Message) {
	pr := r.prs[m.From]
	switch m.Type {
	case MsgAppResp:
		if pr == nil {
			return
		}
		pr.heard, pr.full = r.ticks, m.Full
		// A Fetch ends when the node received its entries, or refused them. The replies to
		// earlier entries (the node sends one when it receives entries and another when they
		// are durable) must not end it: the entries would be fetched again while they are
		// still on their way.
		if pr.fetching && (m.Reject || m.Full || m.Hint >= pr.fetchLo) {
			pr.fetching = false
		}
		if m.Reject {
			hint := m.Hint
			if m.LogTerm > 0 {
				hint = r.log.findConflictByTerm(m.Hint, m.LogTerm)
			}
			if pr.decrTo(m.Index, hint) {
				if pr.state == stateReplicate {
					pr.becomeProbe()
				}
				r.sendAppend(m.From, false)
			}
			return
		}
		moved := pr.update(m.Index, m.Hint)
		if m.Full {
			// It cannot persist entries now: probe once per heartbeat until it can.
			pr.becomeProbe()
			pr.probeSent = true
			if moved && pr.voter && r.maybeCommit() {
				r.bcastAppend(true)
			}
			return
		}
		switch pr.state {
		case stateProbe:
			pr.becomeReplicate(m.Hint)
		case stateSnapshot:
			if pr.match >= pr.snapIndex {
				pr.becomeProbe()
				pr.becomeReplicate(m.Hint)
			}
		}
		if moved && pr.voter && r.maybeCommit() {
			r.bcastAppend(true)
		} else {
			r.sendAppend(m.From, false)
		}
		if m.From == r.transferee && pr.match == r.log.last {
			r.send(Message{Type: MsgTimeoutNow, To: m.From})
		}
	case MsgHeartbeatResp:
		if pr == nil {
			return
		}
		pr.heard, pr.full, pr.probeSent = r.ticks, m.Full, false
		pr.thinksVoter = !pr.voter && m.Hint == 1
		if pr.state == stateReplicate && len(pr.inflight) >= r.opts.MaxInflight {
			pr.inflight = pr.inflight[1:] // the window may be full of lost messages: let one more through
		}
		if pr.voter && pr.match < r.log.last {
			r.sendAppend(m.From, true)
		}
		if m.Context > pr.readRound {
			pr.readRound = m.Context
			if pr.voter {
				r.checkReads()
			}
		}
	case MsgReadIndex:
		r.leaderRead(readReq{ctx: m.Context, from: m.From})
	}
}

// ---------------------------------------------------------------- replication

func (r *Raft) bcastAppend(sendIfEmpty bool) {
	for _, id := range r.opts.Peers {
		if pr := r.prs[id]; pr != nil && pr.voter {
			r.sendAppend(id, sendIfEmpty)
		}
	}
}

func (r *Raft) bcastHeartbeat() {
	for _, id := range r.opts.Peers {
		pr := r.prs[id]
		if pr == nil {
			continue
		}
		m := Message{Type: MsgHeartbeat, To: id, Index: r.confIndex, Commit: min(pr.match, r.log.committed),
			Context: r.readRound}
		if !pr.voter {
			// Late replies from the old pipeline cannot advance a spare.
			m.Commit = pr.retireCommit
			if pr.thinksVoter {
				m.Reject = true
				m.Entries = []Entry{{Type: EntryConfig, Index: r.confIndex, Data: EncodeConfig(r.voters)}}
			}
		}
		r.send(m)
	}
}

func (r *Raft) sendAppend(to string, sendIfEmpty bool) {
	pr := r.prs[to]
	if pr == nil || !pr.voter || pr.paused(r.opts.MaxInflight) {
		return
	}
	prev := pr.next - 1
	prevTerm, ok := r.log.term(prev)
	if !ok || pr.next < r.log.first {
		if r.log.snapIndex > 0 {
			pr.state, pr.snapIndex, pr.probeSent, pr.inflight = stateSnapshot, r.log.snapIndex, false, pr.inflight[:0]
			r.snapshots = append(r.snapshots, to)
		}
		return
	}
	switch {
	case pr.next > r.log.last:
		if sendIfEmpty {
			r.send(Message{Type: MsgApp, To: to, Index: prev, LogTerm: prevTerm, Commit: r.log.committed})
			pr.sent(prev, false)
		}
	case pr.next < r.log.cacheFirst():
		r.fetches = append(r.fetches, Fetch{To: to, Term: r.term, Commit: r.log.committed, PrevIndex: prev,
			PrevTerm: prevTerm, Lo: pr.next, Hi: r.log.cacheFirst(), MaxBytes: r.opts.FetchBytes})
		pr.fetching, pr.fetchAge, pr.fetchLo = true, 0, pr.next
	default:
		ents := r.log.slice(pr.next, r.log.last+1, r.opts.MaxMsgBytes)
		r.send(Message{Type: MsgApp, To: to, Index: prev, LogTerm: prevTerm, Commit: r.log.committed, Entries: ents})
		pr.sent(ents[len(ents)-1].Index, true)
	}
}

// quorumIndex is the highest index durable on a majority of the current voters.
func (r *Raft) quorumIndex() uint64 {
	m := make([]uint64, 0, len(r.voters))
	for _, id := range r.voters {
		if id == r.id {
			m = append(m, r.log.stable)
		} else if pr := r.prs[id]; pr != nil {
			m = append(m, pr.match)
		} else {
			m = append(m, 0)
		}
	}
	if len(m) == 0 {
		return 0
	}
	slices.Sort(m)
	return m[len(m)-(len(m)/2+1)]
}

// maybeCommit applies one configuration at a time. A current-term quorum
// can prove an inherited configuration committed, but entries after the
// change need the new voters' durable acknowledgments.
func (r *Raft) maybeCommit() bool {
	before := r.log.committed
	wasInTerm := r.committedInTerm()
	for r.state == stateLeader {
		q := r.quorumIndex()
		if q <= r.log.committed || !r.log.matchTerm(q, r.term) {
			break
		}
		for i := r.log.committed + 1; i < q; i++ {
			if r.log.entry(i).Type == EntryConfig {
				q = i
				break
			}
		}
		r.commitTo(q)
		if r.confIndex != q {
			break
		}
	}
	if !wasInTerm && r.state == stateLeader && r.committedInTerm() {
		wait := r.readsWait
		r.readsWait = nil
		for _, req := range wait {
			r.queueRead(req)
		}
	}
	return r.log.committed > before
}

// commitTo advances the commit index and applies committed configuration
// changes.
func (r *Raft) commitTo(i uint64) {
	old := r.log.committed
	if r.log.commitTo(i) {
		r.afterCommit(old)
	}
}

func (r *Raft) afterCommit(old uint64) {
	for j := old + 1; j <= r.log.committed; j++ {
		if e := r.log.entry(j); e.Type == EntryConfig {
			if v, err := DecodeConfig(e.Data); err == nil {
				r.applyConfig(v, j)
			}
		}
	}
}

func (r *Raft) setVoters(voters []string, index uint64) {
	r.voters, r.confIndex = voters, index
	if index >= r.removedAt {
		r.removed, r.removedAt = nil, 0
	}
}

func (r *Raft) applyConfig(voters []string, index uint64) {
	r.setVoters(voters, index)
	if r.state != stateLeader {
		if !r.promotable() && r.state != stateFollower {
			r.becomeFollower(r.term, r.lead)
		}
		return
	}
	for _, id := range r.opts.Peers {
		pr := r.prs[id]
		if pr == nil {
			continue
		}
		v := r.isVoter(id)
		if pr.voter && !v {
			pr.retireCommit = min(index, pr.match)
			pr.thinksVoter = true
		}
		if !pr.voter && v {
			pr.becomeProbe()
			pr.heard = r.ticks
		}
		pr.voter = v
	}
	if !r.isVoter(r.id) {
		// This leader was removed: hand leadership to the most up-to-date voter.
		if best := r.bestVoter(); best != None {
			r.send(Message{Type: MsgTimeoutNow, To: best})
		}
		r.becomeFollower(r.term, None)
		return
	}
	r.bcastAppend(false)
}

// ---------------------------------------------------------------- ReadIndex

func (r *Raft) leaderRead(req readReq) {
	if !r.committedInTerm() {
		r.readsWait = append(r.readsWait, req)
		return
	}
	r.queueRead(req)
}

func (r *Raft) queueRead(req readReq) {
	req.index = r.log.committed
	if len(r.voters) == 1 && r.isVoter(r.id) {
		r.readDone(req, true)
		return
	}
	req.round = r.readRound + 1
	r.reads = append(r.reads, req)
	if r.readConfirmed >= r.readRound {
		r.readRound++
		r.bcastHeartbeat()
	}
}

// checkReads releases the reads whose round a majority acknowledged.
func (r *Raft) checkReads() {
	acks := make([]uint64, 0, len(r.voters))
	for _, id := range r.voters {
		if id == r.id {
			acks = append(acks, r.readRound)
		} else if pr := r.prs[id]; pr != nil {
			acks = append(acks, pr.readRound)
		} else {
			acks = append(acks, 0)
		}
	}
	slices.Sort(acks)
	q := acks[len(acks)-(len(acks)/2+1)]
	if q <= r.readConfirmed {
		return
	}
	r.readConfirmed = q
	n := 0
	for n < len(r.reads) && r.reads[n].round <= q {
		r.readDone(r.reads[n], true)
		n++
	}
	r.reads = r.reads[n:]
	if len(r.reads) > 0 && r.readConfirmed >= r.readRound {
		r.readRound++
		r.bcastHeartbeat()
	}
}

func (r *Raft) readDone(req readReq, ok bool) {
	if req.from == None {
		r.readStates = append(r.readStates, ReadState{Ctx: req.ctx, Index: req.index, OK: ok})
		return
	}
	r.send(Message{Type: MsgReadIndexResp, To: req.from, Index: req.index, Context: req.ctx, Reject: !ok})
}

func (r *Raft) failLeaderReads() {
	for _, req := range r.reads {
		r.readDone(req, false)
	}
	for _, req := range r.readsWait {
		r.readDone(req, false)
	}
	r.reads, r.readsWait = nil, nil
}
