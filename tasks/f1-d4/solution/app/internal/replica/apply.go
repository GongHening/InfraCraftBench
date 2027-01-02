// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"context"
	"errors"
	"fmt"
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
			case t.retire:
				n.retire()
			case t.lookup != nil:
				t.lookup()
			case t.ents != nil:
				n.applyEntries(t.ents)
			case t.install != "":
				n.install(t.install)
			case t.snap != nil:
				select {
				case <-t.snap.canceled:
					continue
				default:
				}
				if n.retired {
					// Never compact the log against an empty spare's engine.
					close(t.snap.reply)
					continue
				}
				st := snapState{
					meta: snapMeta{Index: n.fsm.applied, Term: n.fsm.appliedTerm, Clock: n.fsm.clock.Load(),
						Voters: slices.Clone(n.fsm.voters)},
					sess: n.fsm.sess.clone(), cur: n.eng.BeginSnapshot(),
				}
				// Ownership passes only with the unbuffered reply. A canceled
				// request must not leave a cursor pinning future writes.
				select {
				case t.snap.reply <- st:
				case <-t.snap.canceled:
					st.cur.Close()
				case <-n.stopc:
					st.cur.Close()
					return
				}
			}
		}
	}
}

// applyEntries applies committed entries, then answers the writes this node
// proposed and the reads that waited for these entries.
func (n *Node) applyEntries(ents []raft.Entry) {
	if n.retired {
		if err := n.rejoin(ents[0].Index - 1); err != nil {
			n.cfg.Hooks.Fatal("rejoin_failed", err)
		}
		if n.retired {
			return // an accepted snapshot supersedes these entries
		}
	}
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

// retire releases the logical database and invalidates any open snapshot.
// Keep the durable Raft prefix so a future add can resume replication.
func (n *Node) retire() {
	if n.retired {
		return
	}
	n.eng.Reset()
	n.fsm.sess = newSessions()
	n.retired = true
}

// rejoin rebuilds the prefix exactly as on restart, before applying a
// catch-up suffix. Snapshot publication and incoming WAL resets must not
// replace that prefix while it is being replayed.
func (n *Node) rejoin(through uint64) error {
	n.publishMu.Lock()
	defer n.publishMu.Unlock()
	if n.snapHanded.Load() > through {
		return nil
	}
	if err := n.wal.Sync(); err != nil {
		return err
	}
	snaps, err := listSnapshots(n.cfg.DataDir)
	if err != nil {
		return err
	}
	n.fsm = newFSM(n.eng, n.cfg.Members)
	if len(snaps) > 0 {
		if _, err := n.loadSnapshot(snaps[len(snaps)-1].path); err != nil {
			return err
		}
	}
	if err := n.replay(through); err != nil {
		return err
	}
	n.retired = false
	return nil
}

func (n *Node) replay(through uint64) error {
	for n.fsm.applied < through {
		first := n.fsm.applied + 1
		ents, err := n.wal.Entries(first, through+1, 16<<20)
		if err != nil {
			return err
		}
		if len(ents) == 0 || ents[0].Index != first {
			return fmt.Errorf("missing committed log entry %d", first)
		}
		for k := range ents {
			n.fsm.apply(&ents[k])
		}
	}
	return nil
}

func (n *Node) loadSnapshot(path string) (snapMeta, error) {
	meta, err := readSnapshot(path, func(m snapMeta, ss *sessions) {
		n.fsm.sess, n.fsm.voters, n.fsm.confIndex = ss, m.Voters, m.Index
		n.fsm.clock.Store(m.Clock)
	}, func(m *engine.Mutation) { n.eng.Load(m, 0) })
	if err != nil {
		return snapMeta{}, err
	}
	n.eng.SortTombQueue()
	n.fsm.applied, n.fsm.appliedTerm = meta.Index, meta.Term
	return meta, nil
}

// install replaces the state machine with a snapshot received from the
// leader (already durable and verified).
func (n *Node) install(path string) {
	n.eng.Reset()
	meta, err := n.loadSnapshot(path)
	if err != nil {
		n.cfg.Hooks.Fatal("snapshot_install_failed", err)
	}
	n.retired = false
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
	n.recordSnapshot(meta.Index)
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

// recordSnapshot publishes only completed files. A received snapshot can
// finish installing while the writer of an earlier cut is still returning.
func (n *Node) recordSnapshot(index uint64) {
	for prev := n.snapIndex.Load(); index > prev; prev = n.snapIndex.Load() {
		if n.snapIndex.CompareAndSwap(prev, index) {
			break
		}
	}
	if n.cfg.Hooks.SnapshotDone != nil {
		n.cfg.Hooks.SnapshotDone()
	}
}

// snapshotCut takes the cursor, session table and metadata between the same
// two applied entries. The caller holds snapMu, which the apply loop never takes.
func (n *Node) snapshotCut(ctx context.Context) (snapState, error) {
	reply := make(chan snapState)
	n.enqueueApply(applyTask{snap: &snapStart{reply: reply, canceled: ctx.Done()}})
	select {
	case st, ok := <-reply:
		if !ok {
			return snapState{}, ErrSnapshotBusy
		}
		return st, nil
	case <-ctx.Done():
		return snapState{}, ctx.Err()
	case <-n.stopc:
		return snapState{}, errors.New("stopping")
	}
}

// Serialize only publication with a received snapshot's rename and Raft
// handoff. An install can start between the last cursor batch and this check.
func (n *Node) snapshotPublisher(ctx context.Context, st snapState) func(string, string) error {
	return func(tmp, final string) error {
		n.publishMu.Lock()
		defer n.publishMu.Unlock()
		if n.snapHanded.Load() > st.meta.Index || !st.cur.Valid() {
			return ErrSnapshotBusy
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		select {
		case <-n.stopc:
			return errors.New("stopping")
		default:
			return renameSnapshot(tmp, final)
		}
	}
}

// A follower can get a valid ReadIndex from its leader. Retry across short
// elections and partitions within the request budget. Only Done means that
// waitApplied reached the read index on this member.
func (n *Node) snapshotBarrier(ctx context.Context) (uint64, error) {
	for {
		ch := make(chan Outcome, 1)
		n.Read(func(o Outcome) { ch <- o })
		select {
		case o := <-ch:
			if o.Kind == Done {
				return n.applied.Load(), nil
			}
			if o.Kind != NotLeader && o.Kind != Timeout {
				return 0, errors.New("snapshot read barrier failed")
			}
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-n.stopc:
			return 0, errors.New("stopping")
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-n.stopc:
			return 0, errors.New("stopping")
		}
	}
}

// Snapshot takes a local snapshot. An admin request first catches up with
// the leader and must leave time to return the response.
func (n *Node) Snapshot(barrier bool) (uint64, error) {
	if !barrier {
		return n.takeSnapshot(context.Background(), false)
	}
	budget := 119 * time.Second
	if _, used, _ := n.eng.Stats(); used <= 128<<20 {
		budget = 29 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	// A file sync can block in the kernel. The worker keeps ownership of
	// snapMu and the temporary file until it can finish or discard the cut.
	type result struct {
		index uint64
		err   error
	}
	done := make(chan result, 1)
	go func() {
		index, err := n.takeSnapshot(ctx, true)
		done <- result{index, err}
	}()
	select {
	case r := <-done:
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return r.index, r.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-n.drainc:
		return 0, errors.New("draining")
	case <-n.stopc:
		return 0, errors.New("stopping")
	}
}

func (n *Node) takeSnapshot(ctx context.Context, barrier bool) (uint64, error) {
	if !n.snapMu.TryLock() {
		return 0, ErrSnapshotBusy
	}
	defer n.snapMu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	var floor uint64
	if barrier {
		var err error
		if floor, err = n.snapshotBarrier(ctx); err != nil {
			return 0, err
		}
	}
	st, err := n.snapshotCut(ctx)
	if err != nil {
		return 0, err
	}
	if st.meta.Index < floor {
		st.cur.Close()
		return 0, errors.New("snapshot cut precedes the applied read barrier")
	}
	appended := n.wal.Appended()
	_, _, err = writeSnapshot(n.cfg.DataDir, st.meta, st.sess, st.cur, n.snapshotPublisher(ctx, st))
	st.cur.Close()
	if err != nil {
		return 0, err
	}
	n.recordSnapshot(st.meta.Index)
	n.logAtSnap.Store(appended)
	if err := n.compactSnapshot(st.meta); err != nil {
		return 0, err
	}
	return st.meta.Index, nil
}

// A later install may replace the log while Sync is waiting. Check again
// in the Raft loop that owns both installation and compaction.
func (n *Node) compactSnapshot(meta snapMeta) error {
	if n.snapHanded.Load() > meta.Index {
		return nil
	}
	// The reset marker must be durable before older segments go.
	if err := n.wal.Sync(); err != nil {
		return err
	}
	n.removeSnapshotsBefore(meta.Index)
	compacted := make(chan struct{})
	if n.ctrl(func() {
		defer close(compacted)
		if n.snapHanded.Load() > meta.Index {
			return
		}
		n.r.Compact(meta.Index, meta.Term)
		n.r.SetFirstIndex(n.wal.Compact(meta.Index))
	}) {
		select {
		case <-compacted:
		case <-n.loopDone:
			return nil
		}
		// Directory I/O can stall on the shared volume. The Raft loop can
		// serve requests as soon as it has stopped offering these segments.
		n.wal.ReclaimCompacted()
	}
	return nil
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
