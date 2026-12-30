// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"bufio"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"kvref/internal/engine"
	"kvref/internal/raft"
)

func TestSnapshotBarrierWaitsForLocalApply(t *testing.T) {
	n := &Node{readc: make(chan *readReq, 1), stopc: make(chan struct{})}
	defer close(n.stopc)
	n.status.Store(&Status{Role: raft.RoleFollower, Leader: "n2"})
	n.applied.Store(8)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	result := make(chan uint64, 1)
	go func() {
		i, err := n.snapshotBarrier(ctx)
		if err != nil {
			i = 0
		}
		result <- i
	}()
	nextRead := func() *readReq {
		select {
		case r := <-n.readc:
			return r
		case i := <-result:
			t.Fatalf("barrier returned %d without a confirmed index", i)
		case <-ctx.Done():
			t.Fatal("missing ReadIndex request")
		}
		return nil
	}
	n.reads = map[uint64]*readReq{1: nextRead()}
	n.readState(raft.ReadState{Ctx: 1, Index: 11, OK: true})
	n.releaseReads(10)
	if n.readWait.Len() != 1 {
		t.Fatal("barrier stopped waiting before local apply")
	}
	n.applied.Store(11)
	n.releaseReads(11)
	select {
	case i := <-result:
		if i != 11 {
			t.Fatalf("barrier returned %d, want 11", i)
		}
	case <-ctx.Done():
		t.Fatal("barrier did not complete after apply")
	}
}

func TestSnapshotFailedBarrierDoesNotQueueCut(t *testing.T) {
	n := &Node{readc: make(chan *readReq, 1), stopc: make(chan struct{})}
	defer close(n.stopc)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		_, err := n.takeSnapshot(ctx, true)
		finished <- err
	}()
	select {
	case rq := <-n.readc:
		rq.done(Outcome{Kind: NotLeader})
	case <-ctx.Done():
		t.Fatal("missing ReadIndex request")
	}
	if err := <-finished; err == nil || len(n.applyQ) != 0 || n.SnapshotIndex() != 0 {
		t.Fatalf("failed read started a snapshot: err=%v queue=%d", err, len(n.applyQ))
	}
}

type snapshotTestLogger struct{}

func (snapshotTestLogger) Info(string, ...any)  {}
func (snapshotTestLogger) Warn(string, ...any)  {}
func (snapshotTestLogger) Error(string, ...any) {}

func TestInstallInvalidatesSnapshotBetweenBatches(t *testing.T) {
	dir := t.TempDir()
	e := engine.New(1 << 20)
	for _, key := range []string{"a", "b"} {
		e.Load(&engine.Mutation{Kind: engine.MutPut, Key: key, Value: []byte(key), Version: 1}, 0)
	}
	n := &Node{cfg: Config{DataDir: dir}, eng: e, fsm: newFSM(e, nil, 1<<20), log: snapshotTestLogger{}}
	old := snapState{meta: snapMeta{Index: 5, Term: 1}, sess: newSessions(), cur: e.BeginSnapshot()}
	defer old.cur.Close()
	if batch, done := old.cur.Next(1); done || len(batch) != 1 || batch[0].Key != "a" {
		t.Fatal("expected one unread key")
	}
	e.Put([]byte("b"), []byte("later"), false, 0, 0)
	if e.SnapPinned() == 0 {
		t.Fatal("expected an unread value to be pinned")
	}

	replacement := engine.New(1 << 20)
	replacement.Load(&engine.Mutation{Kind: engine.MutPut, Key: "z", Value: []byte("new"), Version: 7}, 0)
	cur := replacement.BeginSnapshot()
	defer cur.Close()
	meta := snapMeta{Index: 9, Term: 2, Clock: 123, Voters: []string{"n1"}, QuotaLimit: 256, QuotaEpoch: 4}
	path, _, err := writeSnapshot(dir, meta, newSessions(), cur, renameSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	n.snapHanded.Store(meta.Index)
	n.snapMu.Lock() // The local snapshot owns this while waiting for apply.
	installed := make(chan struct{})
	go func() {
		n.install(path)
		close(installed)
	}()
	select {
	case <-installed:
		n.snapMu.Unlock()
	case <-time.After(2 * time.Second):
		n.snapMu.Unlock()
		t.Fatal("install blocked on the local snapshot")
	}
	if batch, done := old.cur.Next(16); !done || len(batch) != 0 || old.cur.Valid() || e.SnapPinned() != 0 {
		t.Fatal("old cursor retained or read keys after the install")
	}
	_, _, err = writeSnapshot(dir, old.meta, old.sess, old.cur, n.snapshotPublisher(t.Context(), old))
	if !errors.Is(err, ErrSnapshotBusy) {
		t.Fatalf("superseded snapshot was not discarded: %v", err)
	}
	n.compactSnapshot(old.meta) // No WAL is needed or safe to compact for this cut.
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 1 || files[0].Name() != snapName(9) {
		t.Fatalf("files after stale write: %v (%v)", files, err)
	}
	n.recordSnapshot(5) // A completed earlier rename may report after installation.
	if n.SnapshotIndex() != 9 || n.Applied() != 9 || n.fsm.clock.Load() != 123 || n.fsm.quotaLimit != 256 || n.fsm.quotaEpoch != 4 {
		t.Fatal("an earlier completion regressed the installed metadata")
	}
	if version, value, status, _ := e.Get([]byte("z")); version != 7 || string(value) != "new" || status != engine.OK {
		t.Fatal("installed value changed")
	}
}

func TestSnapshotSupersededAfterLastBatch(t *testing.T) {
	n := &Node{}
	dir := t.TempDir()
	st := snapState{meta: snapMeta{Index: 10, Term: 2}, cur: engine.New(1 << 20).BeginSnapshot()}
	defer st.cur.Close()
	publish := n.snapshotPublisher(t.Context(), st)
	_, _, err := writeSnapshot(dir, st.meta, newSessions(), st.cur, func(tmp, final string) error {
		n.snapHanded.Store(11)
		return publish(tmp, final)
	})
	if !errors.Is(err, ErrSnapshotBusy) {
		t.Fatalf("published an obsolete cut: %v", err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatalf("left obsolete files: %v (%v)", files, err)
	}
}

func TestSnapshotTransferOvertakenByLocalSave(t *testing.T) {
	n := &Node{cfg: Config{DataDir: t.TempDir()}, stopc: make(chan struct{})}
	defer close(n.stopc)
	cur := engine.New(1 << 20).BeginSnapshot()
	defer cur.Close()
	path, _, err := writeSnapshot(t.TempDir(), snapMeta{Index: 12, Term: 3}, newSessions(), cur, renameSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	receiver, sender := net.Pipe()
	defer receiver.Close()
	defer sender.Close()
	done := make(chan bool, 1)
	go func() {
		done <- n.receiveSnapshot(receiver, bufio.NewReader(receiver), "n2", 12, uint64(len(data)))
	}()
	sender.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err := sender.Write(frame(frameSnapData, data[:1])); err != nil {
		t.Fatal(err)
	}
	n.applied.Store(12)
	local := filepath.Join(n.cfg.DataDir, snapName(12))
	if err := os.WriteFile(local, []byte("local"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := sender.Write(frame(frameSnapData, data[1:])); err != nil {
		t.Fatal(err)
	}
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("failed to acknowledge a transfer that was already applied")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("obsolete snapshot reached the Raft handoff")
	}
	if b, err := os.ReadFile(local); err != nil || string(b) != "local" {
		t.Fatalf("local file was replaced or removed: %q, %v", b, err)
	}
}

func TestSnapshotAdminBudgetIncludesRequestHandling(t *testing.T) {
	n := &Node{readc: make(chan *readReq, 1), stopc: make(chan struct{})}
	defer close(n.stopc)
	// The HTTP deadline is still in the future, but even starting a cut
	// now would miss the six-second publication requirement.
	_, err := n.SnapshotContext(t.Context(), time.Now().Add(-7*time.Second))
	if !errors.Is(err, context.DeadlineExceeded) || len(n.readc) != 0 {
		t.Fatalf("late snapshot started a read: err=%v queue=%d", err, len(n.readc))
	}
}

func TestForkUsesParentIndexForPublication(t *testing.T) {
	e := engine.New(1 << 20)
	n := &Node{eng: e, fsm: newFSM(e, nil, 20), applyNote: make(chan struct{}, 1),
		stopc: make(chan struct{}), applyDone: make(chan struct{})}
	n.fsm.applied, n.fsm.appliedTerm = 19, 5
	n.fsm.clock.Store(123)
	n.snapHanded.Store(18)
	// The empty key is the fence. Parent usage is three bytes. The left
	// child inherits nine of the seventeen remaining bytes.
	e.Load(&engine.Mutation{Kind: engine.MutPut, Key: "", Version: 1}, 0)
	e.Load(&engine.Mutation{Kind: engine.MutPut, Key: "a", Value: []byte("v"), Version: 3, ExpireAt: 456}, 0)
	e.Load(&engine.Mutation{Kind: engine.MutDel, Key: "z", Version: 5, TombAt: 100}, 0)
	go n.applyLoop()
	defer func() {
		close(n.stopc)
		<-n.applyDone
	}()
	dir := t.TempDir()
	if err := n.Fork(dir, nil, []byte("m"), []string{"n1"}, true); err != nil {
		t.Fatal(err)
	}
	var keys []engine.Mutation
	meta, err := readSnapshot(filepath.Join(dir, snapName(1)), nil, func(m *engine.Mutation) {
		keys = append(keys, *m)
	})
	if err != nil || meta.Index != 1 || meta.Term != 1 || meta.Clock != 123 || meta.QuotaLimit != -10 {
		t.Fatalf("invalid child metadata: %+v, %v", meta, err)
	}
	if len(keys) != 1 || keys[0].Key != "a" || keys[0].Version != 3 || keys[0].ExpireAt != 456 {
		t.Fatalf("invalid child data: %+v", keys)
	}
}
