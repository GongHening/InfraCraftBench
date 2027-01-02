// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package replica runs a local voter or learner for a shard or the catalog.
// It recovers the node's durable state, drives the Raft core (internal/raft)
// with a clock, a durable log (internal/raftlog), a peer transport and an
// apply loop over the state machine (the engine plus the session table), and
// serves linearizable reads and writes to the KVP server.
//
// Goroutines: the raft loop owns the core and all its inputs; the log writer
// makes entries durable and reports them back; the apply loop applies
// committed entries in order and completes waiting writes and reads; peer
// goroutines move messages; snapshot transfers and log reads for lagging
// followers run on their own. Nothing in the raft loop waits for the disk
// except saving the hard state (term and vote), which must be durable before
// any message that depends on it is sent.
package replica

import (
	"cmp"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"kvref/internal/engine"
	"kvref/internal/raft"
	"kvref/internal/raftlog"
	"kvref/support/wallclock"
)

// NodeInfo is one node of the inventory and its service addresses.
type NodeInfo struct {
	Name  string
	KV    string // exactly as the endpoints file lists it (LeaderHint)
	Admin string
	Peer  string
}

// Logger is the structured logger of the server.
type Logger interface {
	Info(msg string, kv ...any)
	Warn(msg string, kv ...any)
	Error(msg string, kv ...any)
}

// Hooks connect the node to the server's metrics and failure handling.
type Hooks struct {
	ObserveFsync func(time.Duration)
	SnapshotDone func()
	Fatal        func(event string, err error) // must not return (exit code 4)
}

// Config describes a node.
type Config struct {
	Group    string // nonempty when the service owns a shared peer listener
	Clock    ClockAnchor
	Self     string
	Nodes    []NodeInfo // the whole inventory, in inventory order
	Members  []string   // the initial members (config.members); used only on a fresh data volume
	DataDir  string
	Sync     bool // config.sync = always
	Engine   *engine.Engine
	Log      Logger
	Hooks    Hooks
	InitialQuota int64
	// The bytes of the latest log entries the core keeps in memory, and of one read of the
	// log for a lagging follower (0: cacheBytes, fetchBytes).
	CacheBytes, FetchBytes int
}

const (
	tickInterval   = 10 * time.Millisecond
	heartbeatTicks = 10  // 100 ms
	electionTicks  = 100 // 1-2 s
	opDeadline     = 2 * time.Second
	snapWaitMax    = 10 * time.Second
	minSnapLog     = 64 << 20
	cacheBytes     = 64 << 20
	fetchBytes     = 4 << 20
	maxProposal    = 4 << 20
)

// maxQueued is how many bytes of entry data a follower lets wait for its log's writer. A follower whose writer is
// stuck or slow (it waits for a segment that the volume is late with or refuses, or the disk is slow) takes the
// entries of the leader as they come, because the leader's window is freed when it has received them, not when
// they are written: its queue would grow as fast as the leader sends. Past this limit it refuses the entries and
// says it is Full, so that the leader stops sending to it and probes it until it has room again. The limit is
// twice what the client writes of the leader can have in flight (server maxWriteBytes: 64 MiB of data), so a
// follower that merely waits for its segment, as all the nodes of a shared disk do together, is not Full because
// of it, and is not counted out of the majority. The queue passes the limit by the entries of one message. Only
// tests change it, before they start a node.
var maxQueued int64 = 128 << 20

// ErrSnapshotBusy: a snapshot is already being taken.
var ErrSnapshotBusy = errors.New("a snapshot is already in progress")

// Status is a node's published view of the cluster.
type Status struct {
	Node    string
	Role    raft.Role
	Leader  string // node name, "" if unknown
	Term    uint64
	Members []string // the latest committed configuration
	Busy    bool     // leader: a configuration change or leader transfer is in progress
}

type proposal struct {
	data     []byte
	done     func(Outcome) // nil for internal entries
	deadline time.Time
}

type waiter struct {
	term     uint64
	done     func(Outcome)
	deadline time.Time
}

type readReq struct {
	done        func(Outcome)
	deadline    time.Time
	throughTail bool
	minIndex    uint64
	readAt      int64 // leader clock sampled before the read index request
}

type readWaiter struct {
	index uint64
	*readReq
}

type readHeap []readWaiter

func (h readHeap) Len() int           { return len(h) }
func (h readHeap) Less(i, j int) bool { return h[i].index < h[j].index }
func (h readHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *readHeap) Push(x any)        { *h = append(*h, x.(readWaiter)) }
func (h *readHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

type applyTask struct {
	ents    []raft.Entry
	install string     // path of a snapshot received from the leader
	snap    *snapStart // take a local snapshot at this point
	quota   chan Accounting
}

type snapStart struct {
	reply    chan snapState
	canceled <-chan struct{}
}

type snapState struct {
	meta   snapMeta
	sess   *sessions
	cur    *engine.Cursor
	fenced bool
	used   int64
}

type commitWait struct {
	index, term uint64
	done        chan bool
	deadline    time.Time
}

// Node is one node of the replicated service.
type Node struct {
	cfg   Config
	self  string
	info  map[string]NodeInfo
	log   Logger
	eng   *engine.Engine
	fsm   *fsm
	wal   *raftlog.Log
	hs    *raftlog.HardStateFile
	r     *raft.Raft // owned by the raft loop
	peers map[string]*peer
	ln    net.Listener

	recvc    chan raft.Message
	propc    chan *proposal
	readc    chan *readReq
	ctrlc    chan func()
	notec    chan struct{}
	stopc    chan struct{}
	loopDone chan struct{}
	stopOnce sync.Once

	stableMu   sync.Mutex
	stableIdx  uint64
	stableTerm uint64

	applyMu   sync.Mutex
	applyQ    []applyTask
	applyNote chan struct{}
	applyDone chan struct{}

	// Raft loop state.
	applyHanded uint64
	lastLogTs   int64
	leaderBase  int64
	leaderMono  time.Time
	lastPropTs  int64
	held        []*proposal
	logWait     []*proposal // writes waiting for the log's next segment, in order (see propose)
	accepted    int64       // bytes of entry data the core took in this turn of the loop, not yet in the log (see step)
	nextCtx     uint64
	reads       map[uint64]*readReq
	commitWaits []*commitWait
	pub         Status
	lastLead    string
	snapSending map[string]bool

	mu       sync.Mutex
	waiters  map[uint64]*waiter
	readWait readHeap

	status        atomic.Pointer[Status]
	applied       atomic.Uint64
	leaderChanges atomic.Uint64
	snapIndex     atomic.Uint64
	snapMu        sync.Mutex
	recvMu        sync.Mutex
	publishMu     sync.Mutex // final rename and handoff only, never held while waiting for apply
	snapHanded    atomic.Uint64 // latest accepted install, including one awaiting the WAL reset
	logAtSnap     atomic.Int64
}

// Open recovers the node's state from its data directory: the latest
// snapshot, the hard state and the log, applying every entry known to be
// committed. The node does not communicate until Start.
func Open(cfg Config) (*Node, error) {
	n := &Node{
		cfg: cfg, self: cfg.Self, log: cfg.Log, eng: cfg.Engine, info: map[string]NodeInfo{},
		recvc: make(chan raft.Message, 4096), propc: make(chan *proposal, 4096), readc: make(chan *readReq, 4096),
		ctrlc: make(chan func(), 256), notec: make(chan struct{}, 1), stopc: make(chan struct{}),
		loopDone: make(chan struct{}), applyNote: make(chan struct{}, 1), applyDone: make(chan struct{}), reads: map[uint64]*readReq{},
		waiters: map[uint64]*waiter{}, snapSending: map[string]bool{},
	}
	var peers []string
	for _, ni := range cfg.Nodes {
		n.info[ni.Name] = ni
		peers = append(peers, ni.Name)
	}
	if _, ok := n.info[cfg.Self]; !ok {
		return nil, fmt.Errorf("node %q is not in the inventory", cfg.Self)
	}
	dir := cfg.DataDir
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if ents, err := os.ReadDir(dir); err == nil {
		for _, e := range ents {
			if (strings.HasPrefix(e.Name(), "snap-") || strings.HasPrefix(e.Name(), "recv-")) &&
				strings.HasSuffix(e.Name(), ".tmp") {
				os.Remove(filepath.Join(dir, e.Name()))
			}
		}
	}
	n.fsm = newFSM(cfg.Engine, cfg.Members, cfg.InitialQuota)

	// The latest snapshot.
	var meta snapMeta
	snaps, err := listSnapshots(dir)
	if err != nil {
		return nil, err
	}
	if len(snaps) > 0 {
		s := snaps[len(snaps)-1]
		meta, err = readSnapshot(s.path, func(m snapMeta, ss *sessions) {
			n.fsm.sess, n.fsm.voters, n.fsm.confIndex = ss, m.Voters, m.Index
			n.fsm.clock.Store(m.Clock)
		}, func(m *engine.Mutation) { cfg.Engine.Load(m, 0) })
		if err != nil {
			return nil, err
		}
		cfg.Engine.SortTombQueue()
		n.fsm.restoreQuota(meta)
		n.fsm.applied, n.fsm.appliedTerm = meta.Index, meta.Term
		n.snapIndex.Store(meta.Index)
		for _, old := range snaps[:len(snaps)-1] {
			os.Remove(old.path)
		}
	}

	hs, hard, err := raftlog.OpenHardState(dir)
	if err != nil {
		return nil, err
	}
	n.hs = hs
	n.wal, err = raftlog.Open(dir, cfg.Sync, raftlog.Hooks{
		Stable:       n.onStable,
		ObserveFsync: cfg.Hooks.ObserveFsync,
		Fatal:        cfg.Hooks.Fatal,
		RoomChanged:  n.note, // the next segment is there, or the volume refused it: writes that wait go on
	})
	if err != nil {
		return nil, err
	}

	// The log must continue the snapshot; if it does not (a snapshot from the
	// leader was installed but the reset marker did not reach the disk), only
	// the snapshot counts.
	S, T := meta.Index, meta.Term
	base, baseTerm, known := n.wal.Base()
	first, last := n.wal.First(), n.wal.Last()
	terms := n.wal.Terms()
	if base > S {
		return nil, &raftlog.CorruptionError{File: "log", Offset: 0,
			Why: fmt.Sprintf("the log starts after entry %d but the latest snapshot is at %d", base, S)}
	}
	if S > 0 {
		match := base == S && (!known || baseTerm == T)
		if t, ok := n.wal.Term(S); ok && t == T {
			match = true
		}
		if !match {
			n.wal.Reset(S, T)
			if err := n.wal.Sync(); err != nil {
				n.wal.Close()
				n.hs.Close()
				return nil, err
			}
			first, last, terms = S+1, S, nil
		}
	}

	// Apply what is known to be committed.
	commit := max(S, min(n.wal.CommitHint(), last))
	for i := S + 1; i <= commit; {
		ents, err := n.wal.Entries(i, commit+1, 16<<20)
		if err != nil {
			return nil, err
		}
		for k := range ents {
			n.fsm.apply(&ents[k])
		}
		i = ents[len(ents)-1].Index + 1
	}
	n.applied.Store(n.fsm.applied)
	var tail []raft.Entry
	if last > commit {
		if tail, err = n.wal.Entries(commit+1, last+1, 1<<62); err != nil {
			return nil, err
		}
	}
	n.lastLogTs = n.fsm.clock.Load()
	for i := range tail {
		if tail[i].Type == raft.EntryNormal {
			n.lastLogTs = max(n.lastLogTs, commandTs(tail[i].Data))
		}
	}
	n.applyHanded = commit
	n.r = raft.New(raft.Options{
		ID: cfg.Self, Peers: peers, ElectionTicks: electionTicks, HeartbeatTicks: heartbeatTicks,
		MaxMsgBytes: 512 << 10, MaxInflight: 64, LeavingTicks: 1000, Seed: uint64(wallclock.UnixNano()),
		CacheBytes: cmp.Or(cfg.CacheBytes, cacheBytes), FetchBytes: cmp.Or(cfg.FetchBytes, fetchBytes),
	}, raft.Restored{
		Hard: hard, SnapIndex: S, SnapTerm: T, First: first, Last: last, Terms: terms, Tail: tail,
		Committed: commit, Applied: commit, Voters: n.fsm.voters, ConfIndex: n.fsm.confIndex,
	})
	// The log on disk counts toward the next snapshot, as if just written.
	n.logAtSnap.Store(-n.wal.Bytes())
	n.publish()
	n.log.Info("replica recovered", "snapshot_index", S, "applied_index", commit, "last_index", last,
		"term", hard.Term, "members", strings.Join(n.fsm.voters, ","))
	return n, nil
}

// Start opens the peer port and starts the node's goroutines.
func (n *Node) Start() error {
	if n.cfg.Group == "" {
		ln, err := net.Listen("tcp", n.info[n.self].Peer)
		if err != nil {
			return err
		}
		n.ln = ln
	}
	n.peers = map[string]*peer{}
	hello := frame(frameHello, []byte(n.self))
	for _, ni := range n.cfg.Nodes {
		if ni.Name != n.self {
			n.peers[ni.Name] = newPeer(ni.Name, ni.Peer, n.cfg.Group, hello, n.stopc)
		}
	}
	// A fresh shard can elect as soon as its peers open their listeners.
	// Split children start from a committed index-one snapshot without a vote
	// or any entries of their own.
	firstIndex := n.r.LastIndex()
	fresh := firstIndex == 0 || (firstIndex == 1 && n.snapIndex.Load() == 1)
	if hs := n.r.HardState(); hs.Term == 0 && fresh && len(n.cfg.Members) > 0 &&
		n.cfg.Members[0] == n.self {
		go func() {
			time.Sleep(200 * time.Millisecond)
			n.ctrl(n.r.Campaign)
		}()
	}
	if n.ln != nil {
		go n.acceptLoop()
	}
	go n.run()
	go n.applyLoop()
	go n.snapshotLoop()
	return nil
}

// Stop stops the node. The log writes what is queued and is synced, unless it waits for a segment that the volume
// does not give (or is late with): Stop does not wait for that, nor for more than a second or two (raftlog Close).
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		close(n.stopc)
		if n.ln != nil {
			n.ln.Close()
		}
		<-n.loopDone
		n.wal.Close()
		n.hs.Close()
	})
}

// Leading reports whether this node is the leader, and otherwise the KVP
// address of the leader it knows ("" if none).
func (n *Node) Leading() (bool, string) {
	st := n.status.Load()
	if st.Role == raft.RoleLeader {
		return true, ""
	}
	return false, n.hint(st.Leader)
}

func (n *Node) hint(name string) string {
	if name == "" {
		return ""
	}
	return n.info[name].KV
}

// Status returns the node's current view.
func (n *Node) Status() Status { return *n.status.Load() }

// Accounting is the byte ledger and grant at one applied index.
type Accounting struct {
	Used, Limit int64
	Index       uint64
}

func (n *Node) Accounting() (Accounting, bool) {
	reply := make(chan Accounting, 1)
	n.enqueueApply(applyTask{quota: reply})
	select {
	case value := <-reply:
		return value, true
	case <-n.stopc:
		return Accounting{}, false
	case <-time.After(opDeadline):
		return Accounting{}, false
	}
}

// Applied returns the applied index.
func (n *Node) Applied() uint64 { return n.applied.Load() }

// LeaderChanges counts how often the reported leader changed to another node.
func (n *Node) LeaderChanges() uint64 { return n.leaderChanges.Load() }

// SnapshotIndex is the index of the latest durable snapshot.
func (n *Node) SnapshotIndex() uint64 { return n.snapIndex.Load() }

// LogBytes is the size of the log files on disk.
func (n *Node) LogBytes() int64 { return n.wal.Bytes() }

// A retiring shard can stop with work still queued. The buffered reply
// also lets a late completion return after the caller has timed out.
func (n *Node) awaitOutcome(start func(func(Outcome))) Outcome {
	reply := make(chan Outcome, 1)
	start(func(o Outcome) { reply <- o })
	select {
	case o := <-reply:
		return o
	case <-n.stopc:
		return Outcome{Kind: Timeout}
	case <-time.After(opDeadline):
		return Outcome{Kind: Timeout}
	}
}

// WriteSync waits for a committed result or an indefinite outcome.
func (n *Node) WriteSync(cmd []byte) Outcome {
	return n.awaitOutcome(func(done func(Outcome)) { n.Write(cmd, done) })
}

// ReadSync waits for a quorum read, optionally through the leader's log tail.
func (n *Node) ReadSync(throughTail bool) Outcome {
	if throughTail {
		return n.awaitOutcome(n.ReadThroughTail)
	}
	return n.awaitOutcome(n.Read)
}

// Write proposes an encoded command (EncodePut, EncodeDelete). A stopped
// node can leave queued requests unanswered. Use WriteSync when waiting.
func (n *Node) Write(cmd []byte, done func(Outcome)) {
	n.snapRoom()
	p := &proposal{data: cmd, done: done, deadline: time.Now().Add(opDeadline)}
	select {
	case n.propc <- p:
	case <-n.stopc:
		done(Outcome{Kind: Timeout})
	}
}

// snapRoom holds a write back while the snapshot being written keeps more
// than a quarter of the capacity alive in values it has not read yet and the
// state machine has already replaced: a workload that overwrites large values
// faster than the snapshot reads them would otherwise hold the data set twice
// (REQ-F1-RES-002). The writes go on as the snapshot advances. The wait is
// bounded, so that a snapshot that makes no progress cannot stop the writes.
func (n *Node) snapRoom() {
	limit := n.eng.Capacity() / 4
	if n.eng.SnapPinned() <= limit {
		return
	}
	tick := time.NewTicker(2 * time.Millisecond)
	defer tick.Stop()
	end := time.NewTimer(snapWaitMax)
	defer end.Stop()
	for n.eng.SnapPinned() > limit {
		select {
		case <-tick.C:
		case <-end.C:
			return
		case <-n.stopc:
			return
		}
	}
}

// Read waits until a read of the state machine is linearizable: this node
// confirmed with a heartbeat round, started after the call, that it is still
// the leader, and applied everything committed before. On a follower the
// read index comes from the leader. Use ReadSync to also watch for shutdown.
func (n *Node) Read(done func(Outcome)) {
	n.enqueueRead(false, done)
}

// ReadThroughTail waits for the leader to resolve its prior proposals before
// serving a client read. An earlier timed-out write cannot first become
// visible after this read succeeds.
func (n *Node) ReadThroughTail(done func(Outcome)) {
	n.enqueueRead(true, done)
}

func (n *Node) enqueueRead(throughTail bool, done func(Outcome)) {
	rq := &readReq{done: done, deadline: time.Now().Add(opDeadline), throughTail: throughTail}
	select {
	case n.readc <- rq:
	case <-n.stopc:
		done(Outcome{Kind: Timeout})
	}
}

// ctrl runs f in the raft loop.
func (n *Node) ctrl(f func()) bool {
	select {
	case n.ctrlc <- f:
		return true
	case <-n.stopc:
		return false
	}
}

// query runs f in the raft loop. A queued f can run after query returns
// false, so callers can use data written by f only after a true result.
func (n *Node) query(f func(), timeout time.Duration) bool {
	done := make(chan struct{})
	if !n.ctrl(func() { f(); close(done) }) {
		return false
	}
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	case <-n.stopc:
		return false
	}
}

// Lag returns, on the leader, the entries each other member has not
// acknowledged yet.
func (n *Node) Lag() map[string]uint64 {
	var lag map[string]uint64
	if !n.query(func() { lag = n.r.Lag() }, time.Second) {
		return nil
	}
	return lag
}

// Handoff moves leadership to the most up-to-date member before this node
// stops (graceful shutdown), waiting at most timeout.
func (n *Node) Handoff(timeout time.Duration) {
	if n.status.Load().Role != raft.RoleLeader {
		return
	}
	n.query(func() {
		best, bl := "", uint64(0)
		for id, l := range n.r.Lag() {
			if best == "" || l < bl {
				best, bl = id, l
			}
		}
		if best != "" {
			n.r.TransferLeader(best)
		}
	}, timeout)
	end := time.Now().Add(timeout)
	for time.Now().Before(end) && n.status.Load().Role == raft.RoleLeader {
		time.Sleep(5 * time.Millisecond)
	}
}
