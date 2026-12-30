// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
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
	if rd.Commit > n.applyHanded {
		if ents := n.r.CommittedEntries(n.applyHanded+1, rd.Commit); len(ents) > 0 {
			n.enqueueApply(applyTask{ents: ents})
			n.applyHanded = ents[len(ents)-1].Index
		}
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
	if s.Role == raft.RoleLeader && n.pub.Role != raft.RoleLeader {
		n.leaderBase, n.leaderMono = max(time.Now().UnixNano(), n.lastLogTs), time.Now()
		// The leadership clock may already be past an expiry after a restart.
		// Only a timestamp actually present in the log can cover that expiry.
		n.lastPropTs = n.fsm.clock.Load()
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

// clusterNow is the leader's clock for new entries: the wall clock read once
// when it became leader (but never behind the log), advanced by the
// monotonic clock, so that steps of the wall clock do not affect it.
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
	if n.pub.Role != raft.RoleLeader {
		n.failAll(ps, Outcome{Kind: NotLeader, Hint: n.hint(n.pub.Leader)})
		return
	}
	if n.r.Transferee() != raft.None {
		n.held = append(n.held, ps...) // answered when the transfer ends
		return
	}
	room := n.wal.Room()
	if room == raftlog.RoomWait || len(n.logWait) > 0 {
		// The log has little room left and its next segment is only being
		// preallocated: the volume has not refused it, so this is not a full
		// volume. The writes wait for it, in order behind those that already
		// wait. releaseLogWait proposes them when the segment is there, and
		// answers NoSpace if the volume refuses it.
		n.logWait = append(n.logWait, ps...)
		return
	}
	if room == raftlog.RoomFull || !n.r.CanPersist() {
		n.failAll(ps, Outcome{Kind: NoSpace})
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
		if p.done != nil {
			n.waiters[first+uint64(i)] = &waiter{term: term, done: p.done, deadline: p.deadline}
		}
	}
	n.mu.Unlock()
}

// releaseLogWait proposes the writes that waited for the log's next segment,
// now that the log has it or the volume refused it (propose answers NoSpace
// then). A write whose deadline passed while it waited is answered TIMEOUT
// instead, and not proposed: nobody waits for it any more, and it would take
// effect after the client was told it timed out (sweep answers those too, but
// only every 100 ms).
func (n *Node) releaseLogWait() {
	if len(n.logWait) == 0 || n.wal.Room() == raftlog.RoomWait {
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
	if rq.throughTail {
		st := n.r.Soft()
		if st.Role != raft.RoleLeader {
			rq.done(Outcome{Kind: NotLeader, Hint: n.hint(st.Lead)})
			return
		}
		// A new leader's clock is initialized by publish after draining
		// the current batch. Never sample the previous term's clock.
		if n.pub.Role != raft.RoleLeader || st.Term != n.pub.Term {
			rq.done(Outcome{Kind: Timeout})
			return
		}
		// A delayed tick or an unapplied TTL write can leave the FSM
		// clock behind. The read still waits for all earlier writes.
		rq.readAt = n.clusterNow()
		n.maybeTick()
		rq.minIndex = n.r.LastIndex()
	}
	n.nextCtx++
	n.reads[n.nextCtx] = rq
	n.r.ReadIndex(n.nextCtx)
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
	n.waitApplied(max(rs.Index, rq.minIndex), rq)
}

// waitApplied calls done once the state machine has applied index.
func (n *Node) waitApplied(index uint64, rq *readReq) {
	n.mu.Lock()
	if n.applied.Load() >= index {
		n.mu.Unlock()
		rq.done(Outcome{Kind: Done, ReadAt: rq.readAt})
		return
	}
	heap.Push(&n.readWait, readWaiter{index: index, readReq: rq})
	n.mu.Unlock()
}

// releaseReads answers the reads that waited for the applied index.
func (n *Node) releaseReads(applied uint64) {
	var ready []*readReq
	n.mu.Lock()
	for len(n.readWait) > 0 && n.readWait[0].index <= applied {
		ready = append(ready, heap.Pop(&n.readWait).(readWaiter).readReq)
	}
	n.mu.Unlock()
	for _, rq := range ready {
		rq.done(Outcome{Kind: Done, ReadAt: rq.readAt})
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
	var expired []*waiter
	var expiredReads []*readReq
	n.mu.Lock()
	for i := n.readWait.Len() - 1; i >= 0; i-- {
		if now.After(n.readWait[i].deadline) {
			expiredReads = append(expiredReads, n.readWait[i].readReq)
			n.readWait[i].readReq = nil
		}
	}
	if len(expiredReads) > 0 {
		n.readWait = slices.DeleteFunc(n.readWait, func(w readWaiter) bool { return w.readReq == nil })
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
	n.held = keep
	// A write that waited for the log's next segment longer than its deadline
	// was not proposed: the outcome is not NoSpace (the volume did not refuse
	// the segment, it was slow to give it), and nothing happened.
	keep = n.logWait[:0]
	for _, p := range n.logWait {
		if now.After(p.deadline) && p.done != nil {
			p.done(Outcome{Kind: Timeout})
		} else {
			keep = append(keep, p)
		}
	}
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
