// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"bytes"
	"container/heap"
	"encoding/binary"
	"path/filepath"
	"slices"
	"time"

	"kvref/internal/raft"
	"kvref/internal/raftlog"
)

// The raft loop: the only goroutine that touches the core. It takes input
// (ticks, messages, proposals, reads, completed I/O), then performs the work
// the core produced (ready).

// run is the raft loop.
func (n *Node) run() {
	defer close(n.loopDone)
	tick := time.NewTicker(tickInterval)
	defer tick.Stop()
	sweep := time.NewTicker(100 * time.Millisecond)
	defer sweep.Stop()
	for {
		select {
		case <-n.stopc:
			return
		case <-tick.C:
			n.r.Tick()
			n.maybeTick()
		case <-sweep.C:
			n.sweep()
		case m := <-n.recvc:
			n.step(m)
		case p := <-n.propc:
			n.propose(n.collect(p))
		case rq := <-n.readc:
			n.read(rq)
		case f := <-n.ctrlc:
			f()
		case <-n.notec:
			n.progress()
		}
		n.drain()
		n.ready()
	}
}

// drain takes a bounded amount of further input that is already waiting.
func (n *Node) drain() {
	for i := 0; i < 512; i++ {
		select {
		case m := <-n.recvc:
			n.step(m)
		case p := <-n.propc:
			n.propose(n.collect(p))
		case rq := <-n.readc:
			n.read(rq)
		case <-n.notec:
			n.progress()
		default:
			return
		}
	}
}

// collect batches proposals that are already waiting with p.
func (n *Node) collect(p *proposal) []*proposal {
	ps := []*proposal{p}
	size := len(p.data)
	for size < maxProposal && len(ps) < 4096 {
		select {
		case q := <-n.propc:
			ps = append(ps, q)
			size += len(q.data)
			continue
		default:
		}
		break
	}
	return ps
}

// onStable is the log writer's hook.
func (n *Node) onStable(index, term uint64) {
	n.stableMu.Lock()
	n.stableIdx, n.stableTerm = index, term
	n.stableMu.Unlock()
	n.note()
}

// note wakes the raft loop to take progress of the log writer and the apply loop.
func (n *Node) note() {
	select {
	case n.notec <- struct{}{}:
	default:
	}
}

// logFull says whether this node can not take new entries into its log. The core is told (SetFull): it refuses the
// entries of a leader and reports Full to it, and a leader that is told so by a majority answers writes NO_SPACE. That
// is so when the volume refused the log's next segment and little room is left (raftlog Full); a segment that is
// only late is not that. A follower is also full when it holds more than maxQueued bytes of entries for its log's
// writer (and the ones it took in this turn of the loop, not in the log yet); a leader's own queue is bounded by what
// it proposes.
func (n *Node) logFull() bool {
	return n.wal.Full() || (n.pub.Role != raft.RoleLeader && n.wal.Queued()+n.accepted > maxQueued)
}

// step gives the core a message. The entries a follower takes from a MsgApp count against maxQueued from then on, in
// this turn of the loop (ready hands them to the log, which counts them from then on).
func (n *Node) step(m raft.Message) {
	if m.Type == raft.MsgApp && len(m.Entries) > 0 {
		full := n.logFull()
		n.r.SetFull(full) // the core refuses the entries if so
		if !full {
			for i := range m.Entries {
				n.accepted += int64(len(m.Entries[i].Data))
			}
		}
	}
	n.r.Step(m)
}

// progress feeds the core what became durable and applied.
func (n *Node) progress() {
	n.stableMu.Lock()
	i, t := n.stableIdx, n.stableTerm
	n.stableMu.Unlock()
	n.r.SetFull(n.logFull()) // first: the acknowledgment StableTo sends carries it, and the leader sends again when it is not Full
	n.r.StableTo(i, t)
	n.r.AppliedTo(n.applied.Load())
	n.releaseLogWait()
}

// ready performs the work the core produced.
func (n *Node) ready() {
	rd := n.r.Ready()
	n.accepted = 0 // every entry the core took so far is in rd, and goes to the log below
	if rd.HardState != nil {
		if err := n.hs.Save(*rd.HardState); err != nil {
			n.cfg.Hooks.Fatal("fsync_failed", err)
		}
	}
	if rd.Reset != nil {
		n.wal.Reset(rd.Reset.Index, rd.Reset.Term)
		// Queue the reset before exposing the new state to local snapshots.
		// Their pre-compaction WAL sync must include this marker.
		n.enqueueApply(applyTask{install: filepath.Join(n.cfg.DataDir, snapName(rd.Reset.Index))})
	}
	if len(rd.Entries) > 0 {
		for i := range rd.Entries {
			if rd.Entries[i].Type == raft.EntryNormal {
				n.lastLogTs = max(n.lastLogTs, commandTs(rd.Entries[i].Data))
			}
		}
		n.wal.Append(rd.Entries, rd.Commit)
	}
	for i := range rd.Messages {
		if p := n.peers[rd.Messages[i].To]; p != nil {
			p.send(encodeMsg(&rd.Messages[i]))
		}
	}
	for _, to := range rd.Snapshots {
		n.startSnapshotSend(to)
	}
	for _, f := range rd.Fetches {
		go n.fetch(f)
	}
	for _, rs := range rd.ReadStates {
		n.readState(rs)
	}
	spare := n.r.Soft().Role == raft.RoleSpare
	advanced := rd.Commit > n.applyHanded
	if advanced && spare && n.pub.Role == raft.RoleSpare {
		// Retain a catch-up prefix in the WAL. We can evict its durable
		// entries from the Raft cache and replay them once, on admission.
		// Do not advance the externally reported applied index yet.
		n.applyHanded = rd.Commit
		n.r.AppliedTo(rd.Commit)
	} else if advanced {
		if ents := n.r.CommittedEntries(n.applyHanded+1, rd.Commit); len(ents) > 0 {
			n.enqueueApply(applyTask{ents: ents})
			n.applyHanded = ents[len(ents)-1].Index
		}
	}
	if spare && (n.pub.Role != raft.RoleSpare || rd.Reset != nil || advanced) {
		// An in-flight snapshot can arrive after a removal notification,
		// including when this node never caught up to the original add.
		n.enqueueApply(applyTask{retire: true})
	}
	n.publish()
	n.checkCommitWaits()
	if len(n.held) > 0 && n.pub.Role == raft.RoleLeader && n.r.Transferee() == raft.None {
		held := n.held
		n.held = nil
		n.propose(held) // the transfer was aborted
	}
}

// publish updates the shared status when the core's view changed.
func (n *Node) publish() {
	s := n.r.Soft()
	members := n.r.Voters()
	busy := s.Role == raft.RoleLeader && n.r.ConfigBusy()
	if cur := n.status.Load(); cur != nil && s.Role == n.pub.Role && s.Lead == n.pub.Leader &&
		s.Term == n.pub.Term && busy == n.pub.Busy && slices.Equal(members, n.pub.Members) {
		return
	}
	if s.Role == raft.RoleLeader && (n.pub.Role != raft.RoleLeader || n.pub.Term != s.Term) {
		n.leaderMono = time.Now()
		elapsed := n.leaderMono.Sub(processStart)
		n.leaderBase = max(processStart.UnixNano()+int64(elapsed), n.lastLogTs)
		// ReadIndex requires a commit in this term, covering the inherited tail.
		n.lastWrite = 0
		// Elapsed wall time does not mean we have proposed an expiry tick yet.
		n.lastPropTs = n.lastLogTs
	}
	if s.Role != raft.RoleLeader && n.pub.Role == raft.RoleLeader {
		n.failAll(n.held, Outcome{Kind: NotLeader, Hint: n.hint(s.Lead)})
		n.held = nil
		n.failAll(n.logWait, Outcome{Kind: NotLeader, Hint: n.hint(s.Lead)})
		n.logWait = nil
	}
	if s.Lead != "" && s.Lead != n.lastLead {
		n.leaderChanges.Add(1)
		n.lastLead = s.Lead
	}
	if s.Lead != n.pub.Leader || s.Role != n.pub.Role {
		n.log.Info("cluster view", "role", roleName(s.Role), "leader", s.Lead, "term", s.Term)
	}
	n.pub = Status{Node: n.self, Role: s.Role, Leader: s.Lead, Term: s.Term, Members: members, Busy: busy}
	st := n.pub
	n.status.Store(&st)
}

func roleName(r raft.Role) string {
	switch r {
	case raft.RoleLeader:
		return "leader"
	case raft.RoleSpare:
		return "spare"
	}
	return "follower"
}

// failAll answers proposals that were not appended.
func (n *Node) failAll(ps []*proposal, o Outcome) {
	for _, p := range ps {
		if p.done != nil {
			p.done(o)
		}
	}
}

var processStart = time.Now()

// LocalTime keeps the persisted Unix time base but ignores wall clock
// steps during this process, including those just before an election.
func LocalTime() int64 { return processStart.UnixNano() + int64(time.Since(processStart)) }

// clusterNow advances monotonically from at least the inherited log clock.
func (n *Node) clusterNow() int64 { return n.leaderBase + int64(time.Since(n.leaderMono)) }

// stampTs returns the time for a new entry: never behind an earlier one.
func (n *Node) stampTs() int64 {
	ts := max(n.clusterNow(), n.lastPropTs)
	n.lastPropTs = ts
	return ts
}

// propose appends client writes on the leader, stamped with the leader's
// clock, and registers who waits for each entry.
func (n *Node) propose(ps []*proposal) {
	if s := n.r.Soft(); s.Role != raft.RoleLeader || n.pub.Role != raft.RoleLeader || s.Term != n.pub.Term {
		n.failAll(ps, Outcome{Kind: NotLeader, Hint: n.hint(s.Lead)})
		return
	}
	if n.r.Transferee() != raft.None {
		n.held = append(n.held, ps...) // answered when the transfer ends
		return
	}
	room := n.wal.Room()
	if len(n.logWait) > 0 || n.waitForLog(room) {
		// Wait in order while the next segment is being preallocated or
		// while earlier entries still occupy the log's memory budget.
		n.logWait = append(n.logWait, ps...)
		return
	}
	if room == raftlog.RoomFull || !n.r.CanPersist() {
		n.refuseWrites(ps)
		return
	}
	ents := make([]raft.Entry, len(ps))
	for i, p := range ps {
		stamp(p.data, n.stampTs())
		ents[i] = raft.Entry{Type: raft.EntryNormal, Data: p.data}
	}
	first, err := n.r.Propose(ents)
	if err != nil {
		n.failAll(ps, Outcome{Kind: NotLeader, Hint: n.hint(n.r.Soft().Lead)})
		return
	}
	term := n.r.HardState().Term
	n.mu.Lock()
	for i, p := range ps {
		if p.data[0] != opTick {
			n.lastWrite = first + uint64(i)
		}
		if p.done != nil {
			n.waiters[first+uint64(i)] = &waiter{term: term, done: p.done, deadline: p.deadline}
		}
	}
	n.mu.Unlock()
}

// A full log prevents new writes, but a session retry may already have
// executed. Confirm leadership and the committed prefix, then consult the
// session table on its owner goroutine without appending another command.
func (n *Node) refuseWrites(ps []*proposal) {
	type retry struct {
		p           *proposal
		client, seq uint64
	}
	var retries []retry
	for _, p := range ps {
		if p.done == nil {
			continue
		}
		c, ok := decodeCommand(p.data)
		if !ok || !c.session {
			p.done(Outcome{Kind: NoSpace})
			continue
		}
		retries = append(retries, retry{p, c.clientID, c.seq})
	}
	if len(retries) == 0 {
		return
	}
	// A previous uncommitted attempt can still take effect. Do not give
	// a definite rejection for that sequence until its outcome is known.
	pending := map[[2]uint64]bool{}
	n.r.AnyPending(func(e raft.Entry) bool {
		if e.Type == raft.EntryNormal {
			if c, ok := decodeCommand(e.Data); ok && c.session {
				pending[[2]uint64{c.clientID, c.seq}] = true
			}
		}
		return false
	})
	view := ReadView{node: n, term: n.pub.Term}
	n.read(&readReq{deadline: retries[0].p.deadline, done: func(o Outcome) {
		if o.Kind != Done {
			for _, r := range retries {
				r.p.done(o)
			}
			return
		}
		n.enqueueApply(applyTask{lookup: func() {
			for _, r := range retries {
				res, repeated := n.fsm.sess.m[r.client].repeat(r.seq)
				switch {
				case !view.Valid() || (!repeated && pending[[2]uint64{r.client, r.seq}]):
					res = Outcome{Kind: Timeout}
				case !repeated:
					res = Outcome{Kind: NoSpace}
				}
				r.p.done(res)
			}
		}})
	}})
}

// waitForLog distinguishes transient pressure from a volume refusal.
func (n *Node) waitForLog(room raftlog.Room) bool {
	return room == raftlog.RoomWait ||
		(room != raftlog.RoomFull && n.r.LogBacklogBytes() >= maxLeaderBacklog)
}

// releaseLogWait proposes waiting writes once the log has room or the volume
// refused it (propose answers NoSpace then). An already expired command
// must never be appended, even before the next deadline sweep.
func (n *Node) releaseLogWait() {
	if len(n.logWait) == 0 || n.waitForLog(n.wal.Room()) {
		return
	}
	ps := n.logWait
	n.logWait = nil
	now := time.Now()
	live := ps[:0]
	for _, p := range ps {
		if p.done != nil && now.After(p.deadline) {
			p.done(Outcome{Kind: Timeout})
		} else {
			live = append(live, p)
		}
	}
	if len(live) > 0 {
		n.propose(live)
	}
}

// maybeTick proposes an empty command when an expiry or a tombstone
// reclamation is due, so that the state machine's clock reaches it.
func (n *Node) maybeTick() {
	if n.pub.Role != raft.RoleLeader || n.r.Transferee() != raft.None || len(n.logWait) > 0 ||
		n.wal.Room() == raftlog.RoomWait {
		return // writes are waiting for the log, and will carry the clock; the next tick tries again
	}
	due := n.eng.NextDue()
	if due == 0 || due > n.clusterNow() || n.lastPropTs >= due {
		return
	}
	n.propose([]*proposal{{data: encodeTick()}})
}

// read asks the core for a read index; readState answers the request.
func (n *Node) read(rq *readReq) {
	if rq.view.node != nil {
		// Leadership can change between the connection's redirect check
		// and this turn of the loop. Only snapshot barriers may forward.
		s := n.r.Soft()
		if s.Role != raft.RoleLeader || n.pub.Role != raft.RoleLeader || s.Term != n.pub.Term {
			rq.done(Outcome{Kind: NotLeader, Hint: n.hint(s.Lead)})
			return
		}
		rq.view.At, rq.view.term = max(n.clusterNow(), n.lastPropTs), s.Term
		rq.tail = n.readTail(rq.key, rq.view.At)
	}
	n.nextCtx++
	n.reads[n.nextCtx] = rq
	n.r.ReadIndex(n.nextCtx)
}

// If the volume has filled, an earlier proposal may be stuck behind a
// refused segment. A read that observes expiry must still make progress
// when no pending command can change the expired key (REQ-F1-DUR-003).
func (n *Node) readTail(key []byte, at int64) uint64 {
	commit := n.r.Committed()
	if n.lastWrite <= commit || n.applied.Load() < commit ||
		(n.r.CanPersist() && !n.wal.Full()) || !n.eng.ExpiryDue(key, at) {
		return n.lastWrite
	}
	if n.r.AnyPending(func(e raft.Entry) bool {
		if e.Type != raft.EntryNormal {
			return false
		}
		c, ok := decodeCommand(e.Data)
		if !ok {
			return true
		}
		if c.op == opTick {
			return false
		}
		if key != nil {
			return bytes.Equal(key, c.key)
		}
		// A scan may encounter any expired key, including one being
		// created with a new TTL by another pending command.
		return c.ttl != 0 || n.eng.ExpiryDue(c.key, at)
	}) {
		return n.lastWrite
	}
	return commit
}

// readState continues a read once the core knows its read index.
func (n *Node) readState(rs raft.ReadState) {
	rq := n.reads[rs.Ctx]
	if rq == nil {
		return
	}
	delete(n.reads, rs.Ctx)
	if !rs.OK {
		rq.done(Outcome{Kind: NotLeader, Hint: n.hint(n.r.Soft().Lead)})
		return
	}
	n.waitApplied(rs.Index, rq)
}

// waitApplied also covers a new leader whose inherited TTL writes have
// committed but have not reached the engine yet.
func (n *Node) waitApplied(index uint64, rq *readReq) {
	n.mu.Lock()
	if n.applied.Load() < index {
		heap.Push(&n.readWait, readWaiter{index: index, req: rq})
		n.mu.Unlock()
		return
	}
	n.mu.Unlock()
	n.finishRead(rq)
}

func (n *Node) finishRead(rq *readReq) {
	if !rq.view.Valid() {
		rq.done(Outcome{Kind: NotLeader, Hint: n.hint(n.status.Load().Leader)})
		return
	}
	if rq.tail > n.applied.Load() {
		// A write stamped before expiry could still replace the value
		// conditionally. Never project expiry past such a pending write.
		// A tick alone cannot change the outcome, even on a full disk.
		if n.eng.ExpiryDue(rq.key, rq.view.At) {
			n.waitApplied(rq.tail, rq)
			return
		}
		// Nothing in the applied state has expired. Linearize before
		// pending proposals without waiting for their disk I/O.
		rq.view.At = 0
	}
	rq.done(Outcome{Kind: Done, View: rq.view})
}

// releaseReads answers the reads that waited for the applied index.
func (n *Node) releaseReads(applied uint64) {
	var ready []*readReq
	n.mu.Lock()
	for len(n.readWait) > 0 && n.readWait[0].index <= applied {
		ready = append(ready, heap.Pop(&n.readWait).(readWaiter).req)
	}
	n.mu.Unlock()
	for _, rq := range ready {
		n.finishRead(rq)
	}
}

// sweep answers operations that missed their deadline with TIMEOUT, and
// refreshes whether the log can take new entries.
func (n *Node) sweep() {
	n.r.SetFull(n.logFull())
	n.releaseLogWait()
	now := time.Now()
	for ctx, rq := range n.reads {
		if now.After(rq.deadline) {
			delete(n.reads, ctx)
			rq.done(Outcome{Kind: Timeout})
		}
	}
	// A read waiting for an earlier write may outlive the quorum or
	// the leader that accepted the write. Bound this wait as well.
	var expiredReads []*readReq
	var expired []*waiter
	n.mu.Lock()
	liveReads := n.readWait[:0]
	for _, w := range n.readWait {
		if now.After(w.req.deadline) || !w.req.view.Valid() {
			expiredReads = append(expiredReads, w.req)
		} else {
			liveReads = append(liveReads, w)
		}
	}
	if len(expiredReads) > 0 {
		clear(n.readWait[len(liveReads):])
		n.readWait = liveReads
		heap.Init(&n.readWait)
	}
	for idx, w := range n.waiters {
		if now.After(w.deadline) {
			delete(n.waiters, idx)
			expired = append(expired, w)
		}
	}
	n.mu.Unlock()
	for _, rq := range expiredReads {
		rq.done(Outcome{Kind: Timeout})
	}
	for _, w := range expired {
		w.done(Outcome{Kind: Timeout})
	}
	keep := n.held[:0]
	for _, p := range n.held {
		if now.After(p.deadline) && p.done != nil {
			p.done(Outcome{Kind: NotLeader, Hint: n.hint(n.pub.Leader)})
		} else {
			keep = append(keep, p)
		}
	}
	clear(n.held[len(keep):])
	n.held = keep
	// A command that expired waiting for admission was never proposed.
	keep = n.logWait[:0]
	for _, p := range n.logWait {
		if now.After(p.deadline) && p.done != nil {
			p.done(Outcome{Kind: Timeout})
		} else {
			keep = append(keep, p)
		}
	}
	clear(n.logWait[len(keep):])
	n.logWait = keep
}

// checkCommitWaits answers the configuration changes that committed, or
// that never will.
func (n *Node) checkCommitWaits() {
	if len(n.commitWaits) == 0 {
		return
	}
	keep := n.commitWaits[:0]
	for _, w := range n.commitWaits {
		t, ok := n.r.Term(w.index)
		switch {
		case ok && t != w.term:
			w.done <- false // overwritten: it will never commit
		case n.r.Committed() >= w.index && ok:
			w.done <- true
		case n.r.Committed() >= w.index, time.Now().After(w.deadline):
			w.done <- false // compacted away, or nobody waits any more: cannot tell
		default:
			keep = append(keep, w)
		}
	}
	n.commitWaits = keep
}

// fetch serves a lagging follower from the durable log: the entries are
// written from the log straight into the message frame.
func (n *Node) fetch(f raft.Fetch) {
	m := raft.Message{Type: raft.MsgApp, From: n.self, To: f.To, Term: f.Term, Index: f.PrevIndex,
		LogTerm: f.PrevTerm, Commit: f.Commit}
	b := msgHead(getFrame(f.MaxBytes+256), &m, 0)
	countAt := len(b) - 4
	count := 0
	err := n.wal.Read(f.Lo, f.Hi, f.MaxBytes, func(e *raft.Entry) {
		if count == 0 && e.Index != f.Lo {
			count = -1 // the log does not start where the follower needs it
		}
		if count >= 0 {
			b = appendEntry(b, e)
			count++
		}
	})
	if err != nil || count <= 0 {
		putFrame(b)
		n.ctrl(func() { n.r.ReportFetch(f.To) })
		return
	}
	binary.BigEndian.PutUint32(b[countAt:], uint32(count))
	if p := n.peers[f.To]; p != nil {
		p.send(msgEnd(b))
	}
}
