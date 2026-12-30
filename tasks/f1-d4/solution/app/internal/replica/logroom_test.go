// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

// The leader's writes and the log's reserve (REQ-F1-RES-001, REQ-F1-DUR-003). The raft log keeps its next segment
// preallocated ahead of time and takes entries into the reserved space only. A leader whose log has little room left
// while the next segment is only being preallocated (slowly: the nodes share a disk, or the disk is slow) has a
// volume with room: the writes wait for the segment, they are not answered NO_SPACE. A write is answered NO_SPACE,
// without effect, when the volume refused the segment; one that waits too long is answered TIMEOUT, also without
// effect.
//
// The volume is simulated by replacing the log's fallocate (raftlog.SetFallocate). Segments are the real ones (32
// MiB), written in values of 1 MiB; the log is not synced (sync=batch), so that this takes a few seconds.

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"syscall"
	"testing"
	"time"

	"kvref/internal/engine"
	"kvref/internal/raft"
	"kvref/internal/raftlog"
)

// logVolume stands in for the node's data volume as the log's preallocations see it: it gives `segments` more
// segments (-1: any number), then refuses with ENOSPC; holdBack makes the preallocations that start from then on wait.
type logVolume struct {
	mu       sync.Mutex
	hold     chan struct{}
	segments int
}

func (v *logVolume) fallocate(fd int, mode uint32, off, length int64) error {
	v.mu.Lock()
	hold := v.hold
	v.mu.Unlock()
	if hold != nil {
		<-hold
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.segments == 0 {
		return syscall.ENOSPC
	}
	if v.segments > 0 {
		v.segments--
	}
	return fallocateAgain(fd, mode, off, length)
}

func (v *logVolume) holdBack() {
	v.mu.Lock()
	if v.hold == nil {
		v.hold = make(chan struct{})
	}
	v.mu.Unlock()
}

func (v *logVolume) release() {
	v.mu.Lock()
	if v.hold != nil {
		close(v.hold)
		v.hold = nil
	}
	v.mu.Unlock()
}

func (v *logVolume) setSegments(n int) { v.mu.Lock(); v.segments = n; v.mu.Unlock() }

// startLeader runs a one-member cluster on the volume v until the test ends.
func startLeader(t *testing.T, v *logVolume) *Node { return startCluster(t, v, 1)[0] }

// startCluster runs a cluster of size members, in this process, on the volume v until the test ends. It returns the
// nodes with the leader first (the first member of a fresh cluster campaigns at once, and wins).
func startCluster(t *testing.T, v *logVolume, size int) []*Node {
	t.Helper()
	vols := make([]*logVolume, size)
	for i := range vols {
		vols[i] = v
	}
	return startNodes(t, vols, false, nil)
}

// startNodes runs a cluster in this process, until the test ends, with one member for each of the volumes (the
// members may share one: they then share a disk). The log's preallocations of a member are those of its volume.
// fsync[i], if there is one, is called by the log writer of member i after each fsync (sync=always), and may block
// it: a slow disk. It returns the nodes with the leader first.
func startNodes(t *testing.T, vols []*logVolume, alwaysSync bool, fsync map[int]func(time.Duration)) []*Node {
	t.Helper()
	size := len(vols)
	var names, dirs []string
	var infos []NodeInfo
	byDir := map[string]*logVolume{}
	for i := 0; i < size; i++ {
		name := fmt.Sprintf("n%d", i+1)
		ln, _ := net.Listen("tcp", "127.0.0.1:0")
		infos = append(infos, NodeInfo{Name: name, KV: name + "-kv", Admin: name + "-adm", Peer: ln.Addr().String()})
		ln.Close()
		names = append(names, name)
		dir, err := filepath.EvalSymlinks(t.TempDir()) // as /proc/self/fd names the files
		if err != nil {
			t.Fatal(err)
		}
		dirs = append(dirs, dir)
		byDir[dir] = vols[i]
	}
	restore := raftlog.SetFallocate(func(fd int, mode uint32, off, length int64) error {
		if path, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", fd)); err == nil {
			if v := byDir[filepath.Dir(path)]; v != nil {
				return v.fallocate(fd, mode, off, length)
			}
		}
		return fallocateAgain(fd, mode, off, length)
	})
	var nodes []*Node
	t.Cleanup(func() {
		for _, v := range vols {
			v.release() // Stop waits for the log to write what it has queued
			v.setSegments(-1)
		}
		for _, n := range nodes {
			n.Stop()
		}
		restore()
	})
	for i, name := range names {
		n, err := Open(Config{Self: name, Nodes: infos, Members: names, DataDir: dirs[i], Sync: alwaysSync, Engine: engine.New(1 << 30),
			Log: nopLog{}, Hooks: Hooks{ObserveFsync: fsync[i], Fatal: func(ev string, err error) { panic(fmt.Sprint(ev, err)) }}})
		if err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, n)
		if err := n.Start(); err != nil {
			t.Fatal(err)
		}
	}
	var leader *Node
	for end := time.Now().Add(10 * time.Second); leader == nil; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("no leader")
		}
		for _, n := range nodes {
			if n.Status().Role == raft.RoleLeader {
				leader = n
			}
		}
	}
	// The leader first, then the followers.
	for i, n := range nodes {
		if n == leader {
			nodes[0], nodes[i] = nodes[i], nodes[0]
		}
	}
	return nodes
}

var mib = bytes.Repeat([]byte{'m'}, 1<<20)

// write proposes a PUT; the outcome comes on the channel.
func write(n *Node, key string, val []byte) <-chan Outcome {
	ch := make(chan Outcome, 1)
	n.Write(EncodePut([]byte(key), val, false, 0, 0, false, 0, 0), func(o Outcome) { ch <- o })
	return ch
}

// fillUntilHeld writes values of 1 MiB one at a time until a write is not answered: the log is nearly through its
// first segment, the next one is not there, and the write waits for it. It returns that write's key and channel. A
// write that is answered with anything but Done fails the test: the volume has room.
func fillUntilHeld(t *testing.T, n *Node) (string, <-chan Outcome) {
	t.Helper()
	for i := 0; i < 40; i++ {
		key := fmt.Sprintf("fill%02d", i)
		ch := write(n, key, mib)
		select {
		case o := <-ch:
			if o.Kind != Done {
				t.Fatalf("write %d of 1 MiB was answered %+v while the log's next segment was only being preallocated "+
					"and the volume had room", i, o)
			}
		case <-time.After(700 * time.Millisecond):
			return key, ch
		}
	}
	t.Fatal("40 writes of 1 MiB were answered, more than a log segment holds, without the next segment")
	return "", nil
}

func answer(t *testing.T, what string, ch <-chan Outcome, within time.Duration) Outcome {
	t.Helper()
	select {
	case o := <-ch:
		return o
	case <-time.After(within):
		t.Fatalf("%s: no answer within %v", what, within)
		return Outcome{}
	}
}

// canPersist asks the core whether a majority of the voters (here: this node) can persist new entries.
func canPersist(n *Node) bool {
	ok := false
	n.query(func() { ok = n.r.CanPersist() }, time.Second)
	return ok
}

func notApplied(t *testing.T, n *Node, key string) {
	t.Helper()
	if _, _, res, _ := n.eng.Get([]byte(key)); res != engine.NotFound {
		t.Fatalf("%s was refused, and is in the state machine (GET: %d)", key, res)
	}
}

func TestTTLExpiresAfterLeaderChangeWithoutAnotherWrite(t *testing.T) {
	nodes := startCluster(t, &logVolume{segments: -1}, 3)
	key := []byte("expiring")
	put := make(chan Outcome, 1)
	nodes[0].Write(EncodePut(key, []byte("value"), false, 0, 600, false, 0, 0),
		func(result Outcome) { put <- result })
	if result := answer(t, "PUT", put, 2*time.Second); result.Kind != Done || result.Result != engine.OK {
		t.Fatalf("PUT failed: %+v", result)
	}
	nodes[0].Stop()

	var leader *Node
	for deadline := time.Now().Add(5 * time.Second); leader == nil && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		for _, node := range nodes[1:] {
			if node.Status().Role == raft.RoleLeader {
				leader = node
				break
			}
		}
	}
	if leader == nil {
		t.Fatal("no new leader was elected")
	}
	read := make(chan Outcome, 1)
	leader.ReadData(key, func(result Outcome) { read <- result })
	result := answer(t, "read barrier", read, 3*time.Second)
	if result.Kind != Done {
		t.Fatalf("read barrier failed: %+v", result)
	}
	if _, _, status, _ := leader.eng.GetAt(key, result.View.At); status != engine.NotFound || !result.View.Valid() {
		t.Fatal("the first successful read after election must already see expiry")
	}
	leader.Write(EncodePut(key, []byte("new"), true, 0, 0, false, 0, 0),
		func(result Outcome) { put <- result })
	if o := answer(t, "recreate", put, 2*time.Second); o.Kind != Done || o.Result != engine.OK || o.Version != 2 {
		t.Fatalf("recreating an expired key must keep its version history: %+v", o)
	}
}

// A new leader can confirm its read index before applying an inherited
// TTL write. Drive both stages without a timer or a writable log.
func TestReadBarrierExpiry(t *testing.T) {
	const base = int64(time.Second)
	key := []byte("k")
	start := func(readKey []byte, tail uint64) (*Node, chan Outcome) {
		n := &Node{eng: engine.New(1024)}
		n.fsm = newFSM(n.eng, nil)
		n.status.Store(&Status{Role: raft.RoleLeader, Term: 2})
		ch := make(chan Outcome, 1)
		n.reads = map[uint64]*readReq{1: {
			key: readKey, view: ReadView{node: n, term: 2, At: base + int64(300*time.Millisecond)},
			tail: tail, done: func(o Outcome) { ch <- o },
		}}
		n.readState(raft.ReadState{Ctx: 1, Index: 2, OK: true})
		if len(ch) != 0 {
			t.Fatal("answered before applying the read index")
		}
		put := EncodePut(key, []byte("v"), false, 0, 100, false, 0, 0)
		stamp(put, base)
		n.applyEntries([]raft.Entry{
			{Index: 1, Term: 1, Type: raft.EntryNormal, Data: put},
			{Index: 2, Term: 2, Type: raft.EntryNoop},
		})
		return n, ch
	}
	_, other := start([]byte("other"), 3)
	if o := answer(t, "unrelated read", other, time.Second); o.Kind != Done {
		t.Fatalf("unrelated read waited for the pending write: %+v", o)
	}
	n, ch := start(key, 0)
	o := answer(t, "read with no tick", ch, time.Second)
	if o.Kind != Done || !o.View.Valid() {
		t.Fatalf("unexpected read outcome: %+v", o)
	}
	if _, _, res, _ := n.eng.GetAt(key, o.View.At); res != engine.NotFound {
		t.Fatal("GET returned an expired value")
	}
	if n.fsm.clock.Load() != base {
		t.Fatal("a read advanced the replicated clock")
	}
	// A full volume can hold a previously admitted write indefinitely.
	// Only an unrelated write may be skipped when projecting expiry.
	n.lastWrite = 3
	for _, tc := range []struct {
		pending string
		want    uint64
	}{{"other", 2}, {"k", 3}} {
		cmd := EncodeDelete([]byte(tc.pending), false, 0, false, 0, 0)
		stamp(cmd, base+int64(50*time.Millisecond))
		n.r = raft.New(raft.Options{ID: "n", ElectionTicks: 10}, raft.Restored{
			SnapIndex: 2, SnapTerm: 2, First: 3, Last: 3, Committed: 2, Applied: 2, Voters: []string{"n"},
			Tail: []raft.Entry{{Index: 3, Term: 2, Type: raft.EntryNormal, Data: cmd}},
		})
		n.r.SetFull(true)
		for _, k := range [][]byte{key, nil} {
			if tail := n.readTail(k, o.View.At); tail != tc.want {
				t.Fatalf("pending %q, read %q: waiting through %d, want %d", tc.pending, k, tail, tc.want)
			}
		}
	}
	n.status.Store(&Status{Role: raft.RoleFollower, Term: 3})
	if o.View.Valid() {
		t.Fatal("a queued response kept its authority after stepdown")
	}

	// A conditional overwrite proposed while the value was live can
	// commit late. An intervening NOT_FOUND would be impossible.
	n, ch = start(key, 3)
	if len(ch) != 0 {
		t.Fatal("projected expiry through a pending write")
	}
	put := EncodePut(key, []byte("replacement"), true, 1, 0, false, 0, 0)
	stamp(put, base+int64(50*time.Millisecond))
	n.applyEntries([]raft.Entry{{Index: 3, Term: 2, Type: raft.EntryNormal, Data: put}})
	o = answer(t, "read after conditional overwrite", ch, time.Second)
	v, value, res, _ := n.eng.GetAt(key, o.View.At)
	if o.Kind != Done || res != engine.OK || v != 2 || string(value) != "replacement" {
		t.Fatalf("delayed write lost: %+v, version %d, value %q, result %d", o, v, value, res)
	}
}

func TestDrainReleasesSnapshotWait(t *testing.T) {
	n := &Node{eng: engine.New(64), drainc: make(chan struct{}), propc: make(chan *proposal, 1)}
	key := []byte("k")
	n.eng.Put(key, make([]byte, 32), false, 0, 0)
	cur := n.eng.BeginSnapshot()
	defer cur.Close()
	n.eng.Put(key, []byte("new"), false, 0, 0)
	if n.eng.SnapPinned() <= n.eng.Capacity()/4 {
		t.Fatal("snapshot did not pin enough bytes to block admission")
	}
	ch := make(chan Outcome, 1)
	go n.Write(EncodeDelete(key, false, 0, false, 0, 0), func(o Outcome) { ch <- o })
	n.BeginDrain()
	if o := answer(t, "draining a blocked request", ch, time.Second); o.Kind != Timeout || len(n.propc) != 0 {
		t.Fatalf("unexpected outcome or queued proposal while draining: %+v", o)
	}
}

// TestWriteWaitsForAPendingLogSegment: the write that finds the log nearly through its segment, with the next one
// only being preallocated, waits for it; the writes behind it wait too and are applied in order; a read is
// answered meanwhile; when the segment is there they all go on.
func TestWriteWaitsForAPendingLogSegment(t *testing.T) {
	v := &logVolume{segments: -1}
	v.holdBack()
	n := startLeader(t, v)
	_, held := fillUntilHeld(t, n)
	var behind []<-chan Outcome
	for _, s := range []string{"v1", "v2", "v3"} {
		behind = append(behind, write(n, "order", []byte(s)))
	}
	rd := make(chan Outcome, 1)
	n.Read(func(o Outcome) { rd <- o })
	if o := answer(t, "a read while writes wait for the log", rd, 2*time.Second); o.Kind != Done {
		t.Fatalf("read: %+v", o)
	}
	for i, ch := range append([]<-chan Outcome{held}, behind...) {
		select {
		case o := <-ch:
			t.Fatalf("write %d was answered %+v although the log has nowhere to put it yet", i, o)
		case <-time.After(50 * time.Millisecond):
		}
	}
	notApplied(t, n, "order")
	// What the core knows (and a follower would answer) is that this node can persist: the volume is not full.
	time.Sleep(150 * time.Millisecond) // a sweep refreshes it every 100 ms
	if !canPersist(n) {
		t.Fatal("the core was told that the node cannot persist while the log's next segment is only being preallocated: " +
			"as a follower it would refuse entries and report Full, as a leader it would count itself out")
	}
	v.release()
	for i, ch := range append([]<-chan Outcome{held}, behind...) {
		if o := answer(t, fmt.Sprintf("write %d after the segment came", i), ch, 10*time.Second); o.Kind != Done {
			t.Fatalf("write %d: %+v, want Done", i, o)
		}
	}
	if _, val, res, _ := n.eng.Get([]byte("order")); res != engine.OK || string(val) != "v3" {
		t.Fatalf("GET order: %d %q, want the last write, v3", res, val)
	}
	// And the node goes on: the log is in its second segment.
	if o := answer(t, "a later write", write(n, "later", mib), 10*time.Second); o.Kind != Done {
		t.Fatalf("a write after the wait: %+v", o)
	}
}

// TestWriteGetsNoSpaceWhenTheVolumeRefuses: with the volume refusing the next segment, the writes that find the log
// nearly through its segment are answered NO_SPACE at once, with no effect, reads are answered, and writes resume,
// without a restart, when the volume has room (within the 10 s REQ-F1-DUR-003 allows).
func TestWriteGetsNoSpaceWhenTheVolumeRefuses(t *testing.T) {
	v := &logVolume{segments: 0}
	n := startLeader(t, v)
	refused := ""
	for i := 0; i < 40 && refused == ""; i++ {
		key := fmt.Sprintf("fill%02d", i)
		switch o := answer(t, "write "+key, write(n, key, mib), 3*time.Second); o.Kind {
		case Done:
		case NoSpace:
			refused = key
		default:
			t.Fatalf("write %s: %+v", key, o)
		}
	}
	if refused == "" {
		t.Fatal("40 writes of 1 MiB were accepted by a log whose volume refuses its next segment")
	}
	notApplied(t, n, refused)
	waitFor := func(what string, cond func() bool) {
		for end := time.Now().Add(2 * time.Second); !cond(); time.Sleep(10 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("%s: not after 2 s", what)
			}
		}
	}
	waitFor("the core to learn that the node cannot persist", func() bool { return !canPersist(n) })
	rd := make(chan Outcome, 1)
	n.ReadData([]byte("fill00"), func(o Outcome) { rd <- o })
	if o := answer(t, "a read on a full volume", rd, 2*time.Second); o.Kind != Done {
		t.Fatalf("read: %+v", o)
	}
	if _, val, res, _ := n.eng.Get([]byte("fill00")); res != engine.OK || len(val) != 1<<20 {
		t.Fatalf("GET fill00 on a full volume: %d, %d bytes", res, len(val))
	}
	v.setSegments(-1) // space is freed
	waitFor("the core to learn that the node can persist again", func() bool { return canPersist(n) })
	start := time.Now()
	for {
		o := answer(t, "write after space was freed", write(n, "resumed", mib), 3*time.Second)
		if o.Kind == Done {
			break
		}
		if o.Kind != NoSpace || time.Since(start) > 10*time.Second {
			t.Fatalf("write after space was freed, %v later: %+v", time.Since(start), o)
		}
		time.Sleep(50 * time.Millisecond)
	}
	for i := 0; i < 40; i++ { // sustained writes, across a segment
		if o := answer(t, "sustained write", write(n, fmt.Sprintf("after%02d", i), mib), 5*time.Second); o.Kind != Done {
			t.Fatalf("sustained write %d: %+v", i, o)
		}
	}
}

// TestHeldWriteIsRefusedWhenTheVolumeRefusesTheSegment: the write waits for the late segment, then the volume
// refuses it. The write was not proposed: NO_SPACE, without effect.
func TestHeldWriteIsRefusedWhenTheVolumeRefusesTheSegment(t *testing.T) {
	v := &logVolume{segments: -1}
	v.holdBack()
	n := startLeader(t, v)
	_, held := fillUntilHeld(t, n)
	behind := write(n, "behind", []byte("x"))
	v.setSegments(0)
	v.release()
	if o := answer(t, "the held write", held, 5*time.Second); o.Kind != NoSpace {
		t.Fatalf("the held write: %+v, want NoSpace", o)
	}
	if o := answer(t, "the write behind it", behind, 5*time.Second); o.Kind != NoSpace {
		t.Fatalf("the write behind: %+v, want NoSpace", o)
	}
	notApplied(t, n, "behind")
	v.setSegments(-1)
	waitDone := time.Now().Add(10 * time.Second)
	for {
		o := answer(t, "write after space was freed", write(n, "resumed", mib), 3*time.Second)
		if o.Kind == Done {
			return
		}
		if o.Kind != NoSpace || time.Now().After(waitDone) {
			t.Fatalf("write after space was freed: %+v", o)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestHeldWriteTimesOutWhenTheSegmentNeverComes: a write that waits for a segment longer than the operation
// deadline is answered TIMEOUT (nothing was proposed), not NO_SPACE: the volume did not refuse anything.
func TestHeldWriteTimesOutWhenTheSegmentNeverComes(t *testing.T) {
	v := &logVolume{segments: -1}
	v.holdBack()
	n := startLeader(t, v)
	start := time.Now()
	key, held := fillUntilHeld(t, n)
	o := answer(t, "the held write", held, 5*time.Second)
	if o.Kind != Timeout {
		t.Fatalf("the held write: %+v, want Timeout", o)
	}
	if d := time.Since(start); d < opDeadline-time.Second {
		t.Fatalf("answered after %v, before the %v deadline", d, opDeadline)
	}
	notApplied(t, n, key)
	v.release()
	if o := answer(t, "a write once the segment came", write(n, "later", mib), 10*time.Second); o.Kind != Done {
		t.Fatalf("write once the segment came: %+v", o)
	}
}

// TestWaitingWritesKeepTheirOrder: a write that arrives while others wait for the log's next segment goes behind
// them, also when the log has room by then (the loop has not released them yet): the last write of a client is the
// last one applied.
func TestWaitingWritesKeepTheirOrder(t *testing.T) {
	n := startLeader(t, &logVolume{segments: -1})
	first, second := make(chan Outcome, 1), make(chan Outcome, 1)
	mk := func(val string, ch chan Outcome) *proposal {
		return &proposal{data: EncodePut([]byte("order"), []byte(val), false, 0, 0, false, 0, 0),
			done: func(o Outcome) { ch <- o }, deadline: time.Now().Add(opDeadline)}
	}
	waiting := -1
	if !n.query(func() {
		n.logWait = append(n.logWait, mk("v1", first)) // waited for the segment, which is there now
		n.propose([]*proposal{mk("v2", second)})       // arrives before the loop has released v1
		waiting = len(n.logWait)
	}, 5*time.Second) {
		t.Fatal("the raft loop did not run the test's function")
	}
	if waiting != 2 {
		t.Fatalf("%d writes wait, want 2: the later write was proposed ahead of the one that waited", waiting)
	}
	for i, ch := range []chan Outcome{first, second} {
		if o := answer(t, fmt.Sprintf("write v%d", i+1), ch, 5*time.Second); o.Kind != Done {
			t.Fatalf("write v%d: %+v", i+1, o)
		}
	}
	if _, val, res, _ := n.eng.Get([]byte("order")); res != engine.OK || string(val) != "v2" {
		t.Fatalf("GET order: %d %q, want v2: the writes were applied out of order", res, val)
	}
}

// TestHeldWritesAreAnsweredWhenLeadershipIsLost: writes that wait for the log's next segment on a node that stops
// being the leader are answered NOT_LEADER (nothing was proposed); they are not kept for a segment that nobody will
// use them with.
func TestHeldWritesAreAnsweredWhenLeadershipIsLost(t *testing.T) {
	v := &logVolume{segments: -1}
	v.holdBack()
	n := startLeader(t, v)
	_, held := fillUntilHeld(t, n)
	behind := write(n, "behind", []byte("x"))
	// Another node of a later term claims the leadership.
	n.recvc <- raft.Message{Type: raft.MsgHeartbeat, From: "n2", To: "n1", Term: 1000}
	for i, ch := range []<-chan Outcome{held, behind} {
		if o := answer(t, fmt.Sprintf("held write %d after the leadership was lost", i), ch, time.Second); o.Kind != NotLeader {
			t.Fatalf("held write %d: %+v, want NotLeader", i, o)
		}
	}
	notApplied(t, n, "behind")
}

// TestClusterWritesWaitForLateSegments: the nodes of a cluster share a disk, and all their logs wait for the next
// segment at about the same time. The leader holds the writes; the followers, whose logs wait too, take entries and
// do not report Full (the leader would count a majority out and answer NO_SPACE); when the segments come the writes
// go on and the nodes converge.
func TestClusterWritesWaitForLateSegments(t *testing.T) {
	v := &logVolume{segments: -1}
	v.holdBack()
	nodes := startCluster(t, v, 3)
	leader := nodes[0]
	_, held := fillUntilHeld(t, leader)
	time.Sleep(300 * time.Millisecond) // the followers have the entries by now, and their logs are at the end of their segments
	for i, n := range nodes {
		if n.wal.Full() {
			t.Fatalf("node %d: the log is Full while its next segment is only being preallocated", i)
		}
	}
	if !canPersist(leader) { // only a leader knows about the others: the majority of the voters that can persist
		t.Fatal("the leader counts the followers out: they reported Full while their next segment was only being preallocated")
	}
	select {
	case o := <-held:
		t.Fatalf("the held write was answered %+v", o)
	default:
	}
	v.release()
	if o := answer(t, "the held write after the segments came", held, 10*time.Second); o.Kind != Done {
		t.Fatalf("the held write: %+v, want Done", o)
	}
	for i := 0; i < 5; i++ {
		if o := answer(t, "a write after the wait", write(leader, fmt.Sprintf("later%d", i), mib), 10*time.Second); o.Kind != Done {
			t.Fatalf("write later%d: %+v", i, o)
		}
	}
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if nodes[1].Applied() == leader.Applied() && nodes[2].Applied() == leader.Applied() {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("applied: leader %d, followers %d and %d", leader.Applied(), nodes[1].Applied(), nodes[2].Applied())
		}
	}
	for i, n := range nodes[1:] {
		if got, want := dumpEngine(n.eng), dumpEngine(leader.eng); !reflect.DeepEqual(got, want) {
			t.Fatalf("follower %d holds %d keys, the leader %d", i+1, len(got), len(want))
		}
	}
}

// TestHeldWriteThatPassedItsDeadlineIsNotProposed: a write that waited for the log longer than its deadline is
// answered TIMEOUT when the room comes, not proposed (and applied after the client was told TIMEOUT).
func TestHeldWriteThatPassedItsDeadlineIsNotProposed(t *testing.T) {
	n := startLeader(t, &logVolume{segments: -1})
	old, fresh := make(chan Outcome, 1), make(chan Outcome, 1)
	mk := func(key string, ch chan Outcome, deadline time.Time) *proposal {
		return &proposal{data: EncodePut([]byte(key), []byte("v"), false, 0, 0, false, 0, 0),
			done: func(o Outcome) { ch <- o }, deadline: deadline}
	}
	if !n.query(func() {
		n.logWait = append(n.logWait, mk("old", old, time.Now().Add(-time.Millisecond)), mk("fresh", fresh, time.Now().Add(opDeadline)))
		n.releaseLogWait() // the room is there
	}, 5*time.Second) {
		t.Fatal("the raft loop did not run the test's function")
	}
	if o := answer(t, "the write that passed its deadline", old, 2*time.Second); o.Kind != Timeout {
		t.Fatalf("the write that passed its deadline: %+v, want Timeout", o)
	}
	if o := answer(t, "the write behind it", fresh, 5*time.Second); o.Kind != Done {
		t.Fatalf("the write behind it: %+v, want Done", o)
	}
	notApplied(t, n, "old")
}

// follower opens a node as a follower of a cluster of three, without starting it, on the volume v. The test calls step
// and reads what the core answers, as the raft loop would.
func follower(t *testing.T, v *logVolume) *Node {
	t.Helper()
	restore := raftlog.SetFallocate(v.fallocate)
	infos := []NodeInfo{{Name: "n1", KV: "n1-kv"}, {Name: "n2", KV: "n2-kv"}, {Name: "n3", KV: "n3-kv"}}
	n, err := Open(Config{Self: "n2", Nodes: infos, Members: []string{"n1", "n2", "n3"}, DataDir: t.TempDir(),
		Engine: engine.New(1 << 30), Log: nopLog{}, Hooks: Hooks{Fatal: func(ev string, err error) { panic(fmt.Sprint(ev, err)) }}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		v.release()
		v.setSegments(-1)
		n.wal.Close()
		n.hs.Close()
		restore()
	})
	return n
}

// appendEntries builds a MsgApp from n1 (term 1) with count entries of 1 MiB that follow index prev.
func appendEntries(prev uint64, count int) raft.Message {
	m := raft.Message{Type: raft.MsgApp, From: "n1", To: "n2", Term: 1, Index: prev}
	if prev > 0 {
		m.LogTerm = 1
	}
	for i := 0; i < count; i++ {
		m.Entries = append(m.Entries, raft.Entry{Index: prev + 1 + uint64(i), Term: 1, Type: raft.EntryNormal, Data: mib})
	}
	return m
}

// answers are what a follower sent to n1 (the frames ready queued).
type answers chan []byte

// capture makes the node's answers to n1 readable.
func capture(n *Node) answers {
	p := &peer{name: "n1", q: make(chan []byte, 256)}
	n.peers = map[string]*peer{"n1": p}
	return p.q
}

// read returns how many MsgAppResp the node sent since the last call, and whether any said Full.
func (a answers) read(t *testing.T) (count int, full bool) {
	t.Helper()
	for {
		select {
		case f := <-a:
			m, err := decodeMsg(f[5:])
			if err != nil {
				t.Fatal(err)
			}
			if m.Type == raft.MsgAppResp {
				count++
				full = full || m.Full
			}
		default:
			return
		}
	}
}

// stopWithin stops the node and fails the test if that takes longer than d.
func stopWithin(t *testing.T, n *Node, d time.Duration) time.Duration {
	t.Helper()
	done := make(chan struct{})
	start := time.Now()
	go func() { n.Stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("Stop did not return within %v: it waits for a log writer that does not finish (a segment the volume does not give, an fsync that does not end)", d)
	}
	return time.Since(start)
}

// TestStopDoesNotWaitForALogThatCanNotWrite: a leader's log waits for a segment the volume refuses, with entries
// queued that do not fit in what is left of the current one. A server told to stop exits within 5 s
// (REQ-F1-OPS-001): Stop does not wait for the log to write what it can not write.
func TestStopDoesNotWaitForALogThatCanNotWrite(t *testing.T) {
	n := startLeader(t, &logVolume{segments: 0})
	for i := uint64(0); i < 34; i++ { // bypassing the admission: more than the segment holds
		n.wal.Append([]raft.Entry{{Index: 1000 + i, Term: 1, Data: mib}}, 0)
	}
	time.Sleep(300 * time.Millisecond) // the writer reaches the end of the segment and waits
	if d := stopWithin(t, n, 5*time.Second); d > 3*time.Second {
		t.Fatalf("Stop took %v", d)
	}
}

// TestStopWhenTheSegmentWasLateAndThenRefused: a node's log waits for a late segment with entries queued behind the end
// of the current one (a follower that took them while it waited), and the volume then refuses the segment. The node
// stops without waiting for them.
func TestStopWhenTheSegmentWasLateAndThenRefused(t *testing.T) {
	v := &logVolume{segments: -1}
	v.holdBack()
	n := startLeader(t, v)
	for i := uint64(0); i < 34; i++ { // bypassing the admission: more than the segment holds
		n.wal.Append([]raft.Entry{{Index: 1000 + i, Term: 1, Data: mib}}, 0)
	}
	time.Sleep(300 * time.Millisecond) // the writer reaches the end of the segment and waits for the late one
	if n.wal.Full() || n.wal.Queued() == 0 {
		t.Fatalf("Full %v, %d bytes queued: the test needs a writer that waits for a late segment", n.wal.Full(), n.wal.Queued())
	}
	v.setSegments(0) // the volume refuses the segment after all
	v.release()
	for end := time.Now().Add(5 * time.Second); !n.wal.Full(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the log did not learn that the volume refused the segment")
		}
	}
	if d := stopWithin(t, n, 5*time.Second); d > 3*time.Second {
		t.Fatalf("Stop took %v", d)
	}
}

// TestStopDoesNotWaitForAWriterThatIsStuckInAnFsync: the log's writer is in an fsync that does not end (a disk that does
// not answer) with entries queued behind it. Stop waits for the log a little (it may be about to finish), then stops
// without it: a server told to stop exits within 5 s.
func TestStopDoesNotWaitForAWriterThatIsStuckInAnFsync(t *testing.T) {
	gate := make(chan struct{})
	var once sync.Once
	open := func() { once.Do(func() { close(gate) }) }
	n := startNodes(t, []*logVolume{{segments: -1}}, true, map[int]func(time.Duration){0: func(time.Duration) { <-gate }})[0]
	t.Cleanup(open) // before the node is stopped, so that its writer ends
	write(n, "k", mib)
	time.Sleep(100 * time.Millisecond) // the entry is queued behind the writer, which is in its first fsync
	if d := stopWithin(t, n, 5*time.Second); d > 3*time.Second {
		t.Fatalf("Stop took %v", d)
	}
}

// setMaxQueued changes the follower's limit for the test; the nodes of the test are stopped before it ends.
func setMaxQueued(t *testing.T, n int64) {
	t.Helper()
	old := maxQueued
	maxQueued = n
	t.Cleanup(func() { maxQueued = old })
}

// TestFollowerQueueIsBounded: a follower whose log waits for a late segment (the volume has room) takes the entries of
// the leader without saying Full, as nodes that wait together on a shared disk must not be counted out. It does
// not queue them without bound: past maxQueued it refuses them and says Full, so that the leader stops sending
// (it probes the follower until it has room again), and when its writer has caught up, the acknowledgment that
// follows says it is not Full and it takes entries again.
func TestFollowerQueueIsBounded(t *testing.T) {
	setMaxQueued(t, 8<<20)
	v := &logVolume{segments: -1}
	v.holdBack()
	n := follower(t, v)
	out := capture(n)
	for i := uint64(0); i < 29; i++ { // 3 MiB are left in the segment, and the next one is late
		n.wal.Append([]raft.Entry{{Index: 1000 + i, Term: 1, Data: mib}}, 0)
	}
	n.wal.Sync()
	taken := uint64(0)
	for ; taken < 40; taken++ {
		n.step(appendEntries(taken, 1))
		n.ready()
		_, full := out.read(t)
		if n.r.LastIndex() == taken { // refused
			if !full {
				t.Fatalf("entry %d was refused without Full", taken+1)
			}
			break
		}
		if full {
			t.Fatalf("entry %d was taken, with Full: a segment that is only late is not a full volume", taken+1)
		}
	}
	// Two entries fit in the segment, and 8 MiB wait for the next one; the writer places what it can while the
	// entries come, so a few more or fewer are taken.
	if taken < 8 || taken > 12 {
		t.Fatalf("took %d entries of 1 MiB before it refused, want 8 to 12 (3 MiB fit in the segment, 8 MiB may wait)", taken)
	}
	if q := n.wal.Queued(); q > maxQueued+1<<20 {
		t.Fatalf("%d bytes are queued, more than the limit of %d and the entries of one message", q, maxQueued)
	}
	if n.wal.Full() {
		t.Fatal("the log itself is Full while its next segment is only late")
	}
	// The same message again: still refused, still Full, not appended.
	n.step(appendEntries(taken, 1))
	n.ready()
	if _, full := out.read(t); !full || n.r.LastIndex() != taken {
		t.Fatalf("the queue is over the limit and the entry was taken or the answer is not Full (last %d, want %d)", n.r.LastIndex(), taken)
	}

	v.release() // the segment comes: the writer writes the queue
	durable := func() uint64 { n.stableMu.Lock(); defer n.stableMu.Unlock(); return n.stableIdx }
	for end := time.Now().Add(10 * time.Second); durable() != taken; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("the queue was not made durable after the segment came: %d bytes queued, durable through %d of %d",
				n.wal.Queued(), durable(), taken)
		}
	}
	if q := n.wal.Queued(); q != 0 {
		t.Fatalf("%d bytes are still counted as queued after the writer made all durable", q)
	}
	n.progress() // the raft loop does this when the log reports what it made durable
	n.ready()
	count, full := out.read(t)
	if count == 0 || full {
		t.Fatalf("after the writer caught up: %d acknowledgments, Full %v; want one that says it is not Full", count, full)
	}
	n.step(appendEntries(taken, 1))
	n.ready()
	if _, full := out.read(t); full || n.r.LastIndex() != taken+1 {
		t.Fatalf("an entry after the writer caught up: Full %v, last %d, want it taken (%d)", full, n.r.LastIndex(), taken+1)
	}
}

// TestLeaderIsNotFullForItsQueue: the limit on what waits for the log's writer is a follower's; a leader's queue is
// bounded by what it proposes. A leader with more queued than the limit (here the writer waits for a late segment) is
// not Full: it would count itself out of the majority and answer NO_SPACE on a volume that has room.
func TestLeaderIsNotFullForItsQueue(t *testing.T) {
	setMaxQueued(t, 1<<20)
	v := &logVolume{segments: -1}
	v.holdBack()
	n := startLeader(t, v)
	for i := uint64(0); i < 34; i++ { // bypassing the admission: more than the segment holds
		n.wal.Append([]raft.Entry{{Index: 1000 + i, Term: 1, Data: mib}}, 0)
	}
	time.Sleep(300 * time.Millisecond) // the writer reaches the end of the segment and waits for the late one
	if q := n.wal.Queued(); q <= maxQueued {
		t.Fatalf("%d bytes queued, the test needs more than the limit of %d", q, maxQueued)
	}
	full := true
	if !n.query(func() { full = n.logFull() }, 5*time.Second) {
		t.Fatal("the raft loop did not run the test's function")
	}
	if full {
		t.Fatal("a leader is Full because its queue passed the limit that is a follower's")
	}
	time.Sleep(150 * time.Millisecond) // a sweep refreshes what the core was told
	if !canPersist(n) {
		t.Fatal("the leader counts itself out of the majority because its queue passed the limit")
	}
}

// TestFollowerCountsWhatItTookInTheSameTurn: MsgApp that arrive before the loop hands anything to the log (they are
// stepped one after the other in a turn of the loop, and ready follows) count against the limit together.
func TestFollowerCountsWhatItTookInTheSameTurn(t *testing.T) {
	setMaxQueued(t, 4<<20)
	n := follower(t, &logVolume{segments: -1})
	out := capture(n)
	taken := uint64(0)
	for i := 0; i < 8; i++ { // no ready in between
		n.step(appendEntries(taken, 1))
		if n.r.LastIndex() == taken {
			break
		}
		taken++
	}
	if taken != 5 {
		t.Fatalf("took %d entries of 1 MiB in one turn with a limit of 4 MiB, want 5 (the limit is passed by the entries of one message)", taken)
	}
	n.ready()
	if _, full := out.read(t); !full {
		t.Fatal("the answer to the refused MsgApp does not say Full")
	}
	if n.accepted != 0 {
		t.Fatalf("%d bytes still counted as taken in this turn after ready", n.accepted)
	}
}

// TestSlowFollowerInAClusterQueuesABoundedAmount: three nodes, the writer of the third stuck in an fsync (a disk that
// does not answer). The leader and the second node are the majority and every write is answered Done; the third
// node takes entries up to the limit and then refuses (it says Full to a leader that does not need it), instead of
// queueing every entry the leader sends: the leader's window is freed when an entry is received, not when it is
// written. When its disk answers it writes what it holds, tells the leader it is not Full, and catches up: the
// three hold the same data.
func TestSlowFollowerInAClusterQueuesABoundedAmount(t *testing.T) {
	setMaxQueued(t, 4<<20)
	gate := make(chan struct{})
	var once sync.Once
	open := func() { once.Do(func() { close(gate) }) }
	vols := []*logVolume{{segments: -1}, {segments: -1}, {segments: -1}}
	nodes := startNodes(t, vols, true, map[int]func(time.Duration){2: func(time.Duration) { <-gate }})
	t.Cleanup(open) // before the nodes are stopped
	leader, slow := nodes[0], nodes[2]
	if slow.self != "n3" {
		t.Fatalf("the node with the slow disk is %s, and it is not a follower", slow.self)
	}
	for i := 0; i < 24; i++ {
		if o := answer(t, "a write", write(leader, fmt.Sprintf("k%02d", i), mib), 5*time.Second); o.Kind != Done {
			t.Fatalf("write %d: %+v, want Done: the leader and the second node are the majority", i, o)
		}
	}
	time.Sleep(300 * time.Millisecond)
	if q := slow.wal.Queued(); q == 0 || q > maxQueued+1<<20 {
		t.Fatalf("the slow node holds %d bytes for its writer after 24 MiB were written, want some, and at most the limit "+
			"of %d and one entry more", q, maxQueued)
	}
	open()
	for end := time.Now().Add(20 * time.Second); slow.Applied() != leader.Applied() || nodes[1].Applied() != leader.Applied(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("applied: leader %d, second node %d, slow node %d", leader.Applied(), nodes[1].Applied(), slow.Applied())
		}
	}
	for i, n := range nodes[1:] {
		if got, want := dumpEngine(n.eng), dumpEngine(leader.eng); !reflect.DeepEqual(got, want) {
			t.Fatalf("follower %d holds %d keys, the leader %d", i+1, len(got), len(want))
		}
	}
	if o := answer(t, "a write after the slow node caught up", write(leader, "later", mib), 5*time.Second); o.Kind != Done {
		t.Fatalf("write after the catch-up: %+v", o)
	}
}

// fallocateAgain is the real fallocate, again if a signal interrupts it (tmpfs checks for signals while it allocates). The
// simulated volume has counted the segment it gives before it calls it: an interrupted call must not use the segment up.
func fallocateAgain(fd int, mode uint32, off, length int64) error {
	for {
		if err := syscall.Fallocate(fd, mode, off, length); err != syscall.EINTR {
			return err
		}
	}
}
