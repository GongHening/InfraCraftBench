// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"kvref/internal/engine"
	"kvref/internal/raft"
)

type noDeadline struct{}

func (noDeadline) SetReadDeadline(time.Time) error { return nil }

// snapByte is byte i of a test snapshot; it changes from one 1 MiB chunk to
// the next, so a chunk written in the place of another is noticed.
func snapByte(i int) byte { return byte(i*7 + (i>>20)*13) }

// frameSource streams the frames of a test snapshot of size bytes without
// holding the snapshot in memory.
type frameSource struct {
	size, off int
	kind      byte
	pending   []byte
}

func (s *frameSource) Read(p []byte) (int, error) {
	if len(s.pending) == 0 {
		if s.off >= s.size {
			return 0, io.EOF
		}
		k := min(snapChunk, s.size-s.off)
		fr := make([]byte, 5+k)
		binary.BigEndian.PutUint32(fr, uint32(1+k))
		fr[4] = s.kind
		for i := range k {
			fr[5+i] = snapByte(s.off + i)
		}
		s.off += k
		s.pending = fr
	}
	n := copy(p, s.pending)
	s.pending = s.pending[n:]
	return n, nil
}

func frames(size int, kind byte) *bufio.Reader {
	return bufio.NewReader(&frameSource{size: size, kind: kind})
}

// syncCounter checks what is written to it against snapByte and keeps the
// most bytes that were written without a Sync in between.
type syncCounter struct {
	pos       int
	wrong     int // first position that differs, -1 if none
	unsynced  int
	maxUnsync int
	syncs     int
}

func newSyncCounter() *syncCounter { return &syncCounter{wrong: -1} }

func (s *syncCounter) Write(p []byte) (int, error) {
	for j, b := range p {
		if b != snapByte(s.pos+j) && s.wrong < 0 {
			s.wrong = s.pos + j
		}
	}
	s.pos += len(p)
	s.unsynced += len(p)
	s.maxUnsync = max(s.maxUnsync, s.unsynced)
	return len(p), nil
}

func (s *syncCounter) Sync() error {
	s.syncs++
	s.unsynced = 0
	return nil
}

// failingFile fails its failWrite-th Write or its failSync-th Sync.
type failingFile struct {
	*syncCounter
	failWrite, failSync, writes int
}

func (f *failingFile) Write(p []byte) (int, error) {
	if f.writes++; f.writes == f.failWrite {
		return 0, errors.New("write failed")
	}
	return f.syncCounter.Write(p)
}

func (f *failingFile) Sync() error {
	f.syncCounter.Sync()
	if f.syncs == f.failSync {
		return errors.New("sync failed")
	}
	return nil
}

// A received snapshot is synced on the way and not only after its last byte:
// one sync of hundreds of MB holds up the log syncs of the nodes that share
// the storage, and with them every commit (a 1-2 s stall in the join window).
func TestSnapshotReceiveSyncsOnTheWay(t *testing.T) {
	const size = 70 << 20
	f := newSyncCounter()
	if err := copySnapshotData(noDeadline{}, frames(size, frameSnapData), f, size); err != nil {
		t.Fatal(err)
	}
	if f.pos != size || f.wrong >= 0 {
		t.Fatalf("copied %d bytes, first wrong byte at %d; want %d bytes, none wrong", f.pos, f.wrong, size)
	}
	if f.unsynced != 0 {
		t.Fatalf("%d bytes not synced at the end", f.unsynced)
	}
	// Fixed numbers, not derived from recvSyncEvery: a sync after 32 MiB and
	// after 64 MiB, and the last one.
	if limit := 34 << 20; f.maxUnsync > limit {
		t.Fatalf("up to %d bytes were written without a sync, want at most %d", f.maxUnsync, limit)
	}
	if f.syncs != 3 {
		t.Fatalf("%d syncs for %d bytes, want 3", f.syncs, size)
	}
}

func TestSnapshotReceiveFileErrors(t *testing.T) {
	const size = 70 << 20
	for _, c := range []struct {
		failWrite, failSync int
		want                string
	}{
		{failSync: 1, want: "sync failed"},   // the first sync on the way
		{failSync: 2, want: "sync failed"},   // the second
		{failSync: 3, want: "sync failed"},   // the last
		{failWrite: 5, want: "write failed"}, // early
		{failWrite: 70, want: "write failed"},
	} {
		f := &failingFile{syncCounter: newSyncCounter(), failWrite: c.failWrite, failSync: c.failSync}
		err := copySnapshotData(noDeadline{}, frames(size, frameSnapData), f, size)
		if err == nil || errors.Is(err, errSnapStream) || !strings.Contains(err.Error(), c.want) {
			t.Errorf("write %d / sync %d failing: %v, want %q", c.failWrite, c.failSync, err, c.want)
		}
	}
}

func TestSnapshotReceiveRejectsABadStream(t *testing.T) {
	const size = 3 << 20
	for _, c := range []struct {
		name     string
		kind     byte
		announce uint64
	}{
		{"non-data frames", frameRaft, size},
		{"a stream shorter than announced", frameSnapData, size + 1},
		{"a stream longer than announced", frameSnapData, size - 1},
	} {
		if err := copySnapshotData(noDeadline{}, frames(size, c.kind), newSyncCounter(), c.announce); !errors.Is(err, errSnapStream) {
			t.Errorf("%s: %v, want errSnapStream", c.name, err)
		}
	}
	// An empty data frame (a peer could repeat it forever, each one renewing
	// the read deadline) ends the receive.
	empty := io.MultiReader(bytes.NewReader([]byte{0, 0, 0, 1, frameSnapData}), &frameSource{size: size, kind: frameSnapData})
	if err := copySnapshotData(noDeadline{}, bufio.NewReader(empty), newSyncCounter(), size); !errors.Is(err, errSnapStream) {
		t.Errorf("an empty data frame: %v, want errSnapStream", err)
	}
}

// A snapshot that was handed to the apply loop is not received a second time:
// the second copy would replace its file, and when Raft refused it (its log is
// already at that index) the file would be removed before the apply loop read
// it, a fatal error of the node.
func TestSnapshotReceiveOfAHandedSnapshot(t *testing.T) {
	dir := t.TempDir()
	n, err := Open(Config{Self: "n1", Nodes: []NodeInfo{{Name: "n1", KV: "n1-kv", Admin: "n1-adm", Peer: "127.0.0.1:1"}},
		Members: []string{"n1"}, DataDir: dir, Engine: engine.New(1 << 20), Log: nopLog{},
		Hooks: Hooks{Fatal: func(ev string, err error) { panic(fmt.Sprint(ev, err)) }}, CacheBytes: 64 << 10, FetchBytes: 128 << 10})
	if err != nil {
		t.Fatal(err)
	}
	handed := filepath.Join(dir, snapName(42))
	if err := os.WriteFile(handed, []byte("the snapshot being installed"), 0o644); err != nil {
		t.Fatal(err)
	}
	n.snapHanded.Store(42)
	c, other := net.Pipe()
	other.Close() // a receive that read from the stream would fail at once
	defer c.Close()
	if !n.receiveSnapshot(c, bufio.NewReader(c), "n2", 42, 1<<20) {
		t.Fatal("a snapshot already handed to the apply loop was received again")
	}
	if b, err := os.ReadFile(handed); err != nil || string(b) != "the snapshot being installed" {
		t.Fatalf("the handed snapshot's file was replaced or removed: %q, %v", b, err)
	}
	if left, _ := filepath.Glob(filepath.Join(dir, "recv-*")); len(left) != 0 {
		t.Fatalf("receive files left: %v", left)
	}
}

// A member that joins after the leader compacted its log catches up from a
// snapshot that the leader streams to it, then from the log behind it.
func TestCatchUpFromSnapshot(t *testing.T) {
	names := []string{"n1", "n2", "n3", "n4"}
	var infos []NodeInfo
	for _, name := range names {
		ln, _ := net.Listen("tcp", "127.0.0.1:0")
		infos = append(infos, NodeInfo{Name: name, KV: name + "-kv", Admin: name + "-adm", Peer: ln.Addr().String()})
		ln.Close()
	}
	nodes := map[string]*Node{}
	dirs := map[string]string{}
	for _, name := range names {
		dirs[name] = t.TempDir()
		n, err := Open(Config{Self: name, Nodes: infos, Members: names[:3], DataDir: dirs[name], Engine: engine.New(1 << 30),
			Log: nopLog{}, Hooks: Hooks{Fatal: func(ev string, err error) { panic(fmt.Sprint(ev, err)) }},
			CacheBytes: 64 << 10, FetchBytes: 128 << 10})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Start(); err != nil {
			t.Fatal(err)
		}
		defer n.Stop()
		nodes[name] = n
	}
	var leader *Node
	for end := time.Now().Add(10 * time.Second); leader == nil; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("no leader")
		}
		for _, name := range names[:3] {
			if nodes[name].Status().Role == raft.RoleLeader {
				leader = nodes[name]
			}
		}
	}
	// One write at a time. A burst of MiB-sized writes can outrun the preallocation of the next log
	// segment (raftlog's reserve; the four nodes of this process preallocate one at a time): the write
	// then waits for the segment. It is answered neither NoSpace (the volume has room) nor TIMEOUT.
	write := func(from, to, size int) {
		for i := from; i < to; i++ {
			cmd := EncodePut([]byte(fmt.Sprintf("k%d", i)), bytes.Repeat([]byte{byte(i)}, size), false, 0, 0, false, 0, 0)
			ch := make(chan Outcome, 1)
			leader.Write(cmd, func(o Outcome) { ch <- o })
			if o := <-ch; o.Kind != Done {
				t.Fatalf("write %d: %v", i, o)
			}
		}
	}
	// 60 MiB: more than one log segment (raftlog.SegmentBytes), so that the
	// compaction behind the snapshot drops a segment and n4 cannot be served
	// from the log; the snapshot crosses one sync on the way (recvSyncEvery).
	write(0, 60, 1<<20)
	var snap uint64
	for try := 0; ; try++ { // the leader's own snapshot loop may be taking one (60 MiB is near its trigger)
		var err error
		if snap, err = leader.Snapshot(true); err == nil {
			break
		}
		if !errors.Is(err, ErrSnapshotBusy) || try == 200 {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	write(60, 160, 1500) // a log tail behind the snapshot
	rec := httptest.NewRecorder()
	leader.changeMembers(rec, "/admin/v1", "n4", true)
	if rec.Code != http.StatusOK {
		t.Fatalf("adding n4: %d %s", rec.Code, rec.Body)
	}
	n4 := nodes["n4"]
	for end := time.Now().Add(30 * time.Second); n4.Applied() < leader.Applied(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("n4 applied %d of %d", n4.Applied(), leader.Applied())
		}
	}
	if got := n4.snapHanded.Load(); got < snap {
		t.Fatalf("n4 was handed snapshot %d, the leader's is %d: not served from the snapshot", got, snap)
	}
	if n4.SnapshotIndex() < snap {
		t.Fatalf("n4's snapshot index is %d, want at least %d", n4.SnapshotIndex(), snap)
	}
	if got, want := dumpEngine(n4.eng), dumpEngine(leader.eng); !reflect.DeepEqual(got, want) {
		t.Fatalf("n4 holds %d keys, the leader %d", len(got), len(want))
	}
	if left, _ := filepath.Glob(filepath.Join(dirs["n4"], "recv-*")); len(left) != 0 {
		t.Fatalf("receive files left on n4: %v", left)
	}
	if r := n4.Status().Role; r != raft.RoleFollower {
		t.Fatalf("n4 has role %d", r)
	}
}
