// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"context"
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
	defer close(n.applyDone)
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
			case t.quota != nil:
				_, used, _ := n.eng.Stats()
				t.quota <- Accounting{Used: used, Limit: n.fsm.quotaLimit, Index: n.fsm.applied}
			case t.snap != nil:
				select {
				case <-t.snap.canceled:
					continue
				default:
				}
				_, used, _ := n.eng.Stats()
				st := snapState{
					meta: snapMeta{Index: n.fsm.applied, Term: n.fsm.appliedTerm, Clock: n.fsm.clock.Load(),
						Voters: slices.Clone(n.fsm.voters), QuotaEpoch: n.fsm.quotaEpoch, QuotaLimit: n.fsm.quotaLimit},
					sess: n.fsm.sess.clone(), cur: n.eng.BeginSnapshot(),
					fenced: n.eng.Fenced(), used: used,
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
	n.fsm.restoreQuota(meta)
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
	case st := <-reply:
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

// Read asks this shard's group for a ReadIndex. Only Done means that the
// shard's local state machine has applied through that position.
func (n *Node) snapshotBarrier(ctx context.Context) (uint64, error) {
	ch := make(chan Outcome, 1)
	n.Read(func(o Outcome) { ch <- o })
	select {
	case o := <-ch:
		if o.Kind != Done {
			return 0, errors.New("snapshot read barrier failed")
		}
		return n.applied.Load(), nil
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-n.stopc:
		return 0, errors.New("stopping")
	}
}

// Snapshot takes a local snapshot, optionally after a read barrier.
func (n *Node) Snapshot(barrier bool) (uint64, error) {
	if barrier {
		return n.SnapshotContext(context.Background(), time.Now())
	}
	if !n.snapMu.TryLock() {
		return 0, ErrSnapshotBusy
	}
	defer n.snapMu.Unlock()
	meta, err := n.takeSnapshot(context.Background(), false)
	if err == nil {
		err = n.compactSnapshot(meta)
	}
	return meta.Index, err
}

// SnapshotContext bounds an admin request, including time spent waiting for
// the shard to catch up. Reach rename within six seconds and allow up to
// eight seconds in total for durable publication and the response.
func (n *Node) SnapshotContext(ctx context.Context, started time.Time) (uint64, error) {
	if !n.snapMu.TryLock() {
		return 0, ErrSnapshotBusy
	}
	ctx, cancel := context.WithDeadline(ctx, started.Add(8*time.Second))
	defer cancel()
	beforeRename, cancelRename := context.WithDeadline(ctx, started.Add(6*time.Second))
	defer cancelRename()
	// A file sync can block in the kernel. The worker keeps ownership of
	// snapMu and the temporary file until it can finish or discard the cut.
	type result struct {
		index uint64
		err   error
	}
	done := make(chan result, 1)
	go func() {
		defer n.snapMu.Unlock()
		meta, err := n.takeSnapshot(beforeRename, true)
		// Publication and counters are complete. Flushing later WAL writes
		// for compaction must not consume the HTTP response budget.
		done <- result{meta.Index, err}
		if err == nil {
			if err := n.compactSnapshot(meta); err != nil {
				n.log.Warn("snapshot compaction skipped", "err", err.Error())
			}
		}
	}()
	select {
	case r := <-done:
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return r.index, r.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-n.stopc:
		return 0, errors.New("stopping")
	}
}

// takeSnapshot persists one cut under snapMu.
func (n *Node) takeSnapshot(ctx context.Context, barrier bool) (snapMeta, error) {
	if err := ctx.Err(); err != nil {
		return snapMeta{}, err
	}
	var floor uint64
	if barrier {
		var err error
		if floor, err = n.snapshotBarrier(ctx); err != nil {
			return snapMeta{}, err
		}
	}
	st, err := n.snapshotCut(ctx)
	if err != nil {
		return snapMeta{}, err
	}
	defer st.cur.Close()
	if st.meta.Index < floor {
		return snapMeta{}, errors.New("snapshot cut precedes the applied read barrier")
	}
	appended := n.wal.Appended()
	_, _, err = writeSnapshot(n.cfg.DataDir, st.meta, st.sess, st.cur, n.snapshotPublisher(ctx, st))
	if err != nil {
		return snapMeta{}, err
	}
	n.recordSnapshot(st.meta.Index)
	n.logAtSnap.Store(appended)
	return st.meta, nil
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
	n.ctrl(func() {
		if n.snapHanded.Load() > meta.Index {
			return
		}
		n.r.Compact(meta.Index, meta.Term)
		n.r.SetFirstIndex(n.wal.Compact(meta.Index))
	})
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
