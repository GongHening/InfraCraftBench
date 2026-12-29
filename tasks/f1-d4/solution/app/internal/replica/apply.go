// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"errors"
	"os"
	"slices"
	"time"

	"kvref/internal/engine"
	"kvref/internal/raft"
)

// The apply loop applies committed entries in order, installs snapshots
// received from the leader, and is where local snapshots start (between two
// entries, so that a snapshot is the state at exactly one index).

// enqueueApply hands work to the apply loop without ever blocking the raft
// loop (the queue is unbounded; its entries are in the core's cache anyway).
func (n *Node) enqueueApply(t applyTask) {
	n.applyMu.Lock()
	n.applyQ = append(n.applyQ, t)
	n.applyMu.Unlock()
	select {
	case n.applyNote <- struct{}{}:
	default:
	}
}

// applyLoop performs the queued work in order.
func (n *Node) applyLoop() {
	for {
		n.applyMu.Lock()
		tasks := n.applyQ
		n.applyQ = nil
		n.applyMu.Unlock()
		if len(tasks) == 0 {
			select {
			case <-n.applyNote:
				continue
			case <-n.stopc:
				return
			}
		}
		for _, t := range tasks {
			switch {
			case t.ents != nil:
				n.applyEntries(t.ents)
			case t.install != "":
				n.install(t.install)
			case t.snap != nil:
				cur := n.eng.BeginSnapshot()
				t.snap.reply <- snapState{
					meta: snapMeta{Index: n.fsm.applied, Term: n.fsm.appliedTerm, Clock: n.fsm.clock.Load(),
						Voters: slices.Clone(n.fsm.voters)},
					sess: n.fsm.sess.clone(), cur: cur,
				}
			}
		}
	}
}

// applyEntries applies committed entries, then answers the writes this node
// proposed and the reads that waited for these entries.
func (n *Node) applyEntries(ents []raft.Entry) {
	type completion struct {
		w *waiter
		o Outcome
	}
	var done []completion
	outcomes := make([]Outcome, len(ents))
	has := make([]bool, len(ents))
	for i := range ents {
		outcomes[i], has[i] = n.fsm.apply(&ents[i])
	}
	n.mu.Lock()
	for i := range ents {
		w := n.waiters[ents[i].Index]
		if w == nil {
			continue
		}
		delete(n.waiters, ents[i].Index)
		o := outcomes[i]
		if w.term != ents[i].Term {
			o = Outcome{Kind: NotLeader} // our entry was replaced: it never took effect
		} else if !has[i] {
			o = Outcome{Kind: Done}
		}
		done = append(done, completion{w, o})
	}
	n.mu.Unlock()
	last := ents[len(ents)-1].Index
	n.applied.Store(last)
	n.releaseReads(last)
	for _, c := range done {
		if c.o.Kind == NotLeader {
			c.o.Hint = n.hint(n.status.Load().Leader)
		}
		c.w.done(c.o)
	}
	n.note()
}

// install replaces the state machine with a snapshot received from the
// leader (already durable and verified).
func (n *Node) install(path string) {
	n.eng.Reset()
	meta, err := readSnapshot(path, func(m snapMeta, ss *sessions) {
		n.fsm.sess, n.fsm.voters, n.fsm.confIndex = ss, m.Voters, m.Index
		n.fsm.clock.Store(m.Clock)
	}, func(m *engine.Mutation) { n.eng.Load(m, 0) })
	if err != nil {
		n.cfg.Hooks.Fatal("snapshot_install_failed", err)
	}
	n.eng.SortTombQueue()
	n.fsm.applied, n.fsm.appliedTerm = meta.Index, meta.Term
	n.applied.Store(meta.Index)
	var gone []*waiter
	n.mu.Lock()
	for idx, w := range n.waiters {
		if idx <= meta.Index {
			delete(n.waiters, idx)
			gone = append(gone, w)
		}
	}
	n.mu.Unlock()
	for _, w := range gone {
		w.done(Outcome{Kind: Timeout})
	}
	n.releaseReads(meta.Index)
	if meta.Index > n.snapIndex.Load() {
		n.snapIndex.Store(meta.Index)
	}
	n.removeSnapshotsBefore(meta.Index)
	n.log.Info("snapshot installed", "index", meta.Index, "term", meta.Term)
	n.note()
}

func (n *Node) removeSnapshotsBefore(index uint64) {
	snaps, _ := listSnapshots(n.cfg.DataDir)
	for _, s := range snaps {
		if s.index < index {
			os.Remove(s.path)
		}
	}
}

// Snapshot takes a snapshot now and compacts the log behind it. With
// barrier, a member first catches up with the leader's commit index, so the
// snapshot covers every write acknowledged before the call.
func (n *Node) Snapshot(barrier bool) (uint64, error) {
	if !n.snapMu.TryLock() {
		return 0, ErrSnapshotBusy
	}
	defer n.snapMu.Unlock()
	if barrier && n.status.Load().Role != raft.RoleSpare {
		ch := make(chan Outcome, 1)
		n.Read(func(o Outcome) { ch <- o })
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
		}
	}
	reply := make(chan snapState, 1)
	n.enqueueApply(applyTask{snap: &snapStart{reply: reply}})
	var st snapState
	select {
	case st = <-reply:
	case <-n.stopc:
		return 0, errors.New("stopping")
	}
	appended := n.wal.Appended()
	_, _, err := writeSnapshot(n.cfg.DataDir, st.meta, st.sess, st.cur)
	st.cur.Close()
	if err != nil {
		return 0, err
	}
	if st.meta.Index > n.snapIndex.Load() {
		n.snapIndex.Store(st.meta.Index)
	}
	n.logAtSnap.Store(appended)
	n.removeSnapshotsBefore(st.meta.Index)
	n.wal.Sync() // a reset marker must be durable before older segments go
	compacted := make(chan struct{})
	if n.ctrl(func() {
		n.r.Compact(st.meta.Index, st.meta.Term)
		n.r.SetFirstIndex(n.wal.Compact(st.meta.Index))
		close(compacted)
	}) {
		select {
		case <-compacted:
		case <-n.loopDone:
		}
		// Directory I/O can stall on the shared volume. The Raft loop can
		// serve requests as soon as it has stopped offering these segments.
		n.wal.ReclaimCompacted()
	}
	if n.cfg.Hooks.SnapshotDone != nil {
		n.cfg.Hooks.SnapshotDone()
	}
	return st.meta.Index, nil
}

// snapshotLoop snapshots once the log written since the last snapshot
// exceeds max(64 MiB, used bytes), as the single-node server does; this
// bounds the data volume to about three times the live data.
func (n *Node) snapshotLoop() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-t.C:
		case <-n.stopc:
			return
		}
		_, used, _ := n.eng.Stats()
		if n.wal.Appended()-n.logAtSnap.Load() > max(minSnapLog, used) {
			if _, err := n.Snapshot(false); err != nil && !errors.Is(err, ErrSnapshotBusy) {
				n.log.Warn("snapshot failed", "err", err.Error())
			}
		}
	}
}
