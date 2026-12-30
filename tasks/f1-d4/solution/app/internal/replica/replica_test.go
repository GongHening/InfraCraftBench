// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"bufio"
	"bytes"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"kvref/internal/engine"
	"kvref/internal/raft"
)

func TestCommandCodec(t *testing.T) {
	for _, tc := range []struct {
		data []byte
		want command
	}{
		{EncodePut([]byte("k"), []byte("v"), false, 0, 0, false, 0, 0), command{op: opPut, key: []byte("k"), value: []byte("v")}},
		{EncodePut([]byte("k"), nil, true, 7, 1500, true, 9, 3), command{op: opPut, cond: true, expected: 7, ttl: 1500,
			session: true, clientID: 9, seq: 3, key: []byte("k"), value: []byte{}}},
		{EncodeDelete([]byte("key"), true, 2, true, 5, 6), command{op: opDel, cond: true, expected: 2, session: true,
			clientID: 5, seq: 6, key: []byte("key")}},
	} {
		stamp(tc.data, 12345)
		tc.want.ts = 12345
		got, ok := decodeCommand(tc.data)
		if !ok || !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("decode %x: %+v %v, want %+v", tc.data, got, ok, tc.want)
		}
		if _, ok := decodeCommand(tc.data[:len(tc.data)-1]); ok {
			t.Fatal("truncated command accepted")
		}
	}
	tick := encodeTick()
	stamp(tick, 7)
	if c, ok := decodeCommand(tick); !ok || c.op != opTick || c.ts != 7 {
		t.Fatalf("tick: %+v %v", c, ok)
	}
}

func TestMessageCodec(t *testing.T) {
	m := raft.Message{Type: raft.MsgApp, From: "n1", To: "n2", Term: 3, LogTerm: 2, Index: 10, Commit: 9, Hint: 4,
		Context: 77, Reject: true, Full: true, Entries: []raft.Entry{
			{Index: 11, Term: 3, Type: raft.EntryNormal, Data: []byte("abc")},
			{Index: 12, Term: 3, Type: raft.EntryNoop},
		}}
	b := encodeMsg(&m)
	if int(b[0])<<24|int(b[1])<<16|int(b[2])<<8|int(b[3]) != len(b)-4 || b[4] != frameRaft {
		t.Fatal("bad frame header")
	}
	got, err := decodeMsg(b[5:])
	if err != nil || !reflect.DeepEqual(got, m) {
		t.Fatalf("round trip: %+v %v", got, err)
	}
	if _, err := decodeMsg(b[5 : len(b)-1]); err == nil {
		t.Fatal("truncated message accepted")
	}
}

type entryGen struct {
	rng   *rand.Rand
	idx   uint64
	ts    int64
	cids  []uint64
	seqs  map[uint64]uint64
	sent  map[uint64][]uint64
	value []byte
}

func newGen(seed uint64) *entryGen {
	g := &entryGen{rng: rand.New(rand.NewPCG(seed, 3)), ts: 1e18, seqs: map[uint64]uint64{}, sent: map[uint64][]uint64{}}
	for i := 0; i < 5; i++ {
		g.cids = append(g.cids, g.rng.Uint64()|1)
	}
	return g
}

// next returns a random normal entry: writes with and without conditions,
// TTLs and sessions (new, repeated, out of order), ticks, and clock jumps
// that make tombstones, TTLs and sessions expire.
func (g *entryGen) next() raft.Entry {
	g.idx++
	g.ts += int64(g.rng.IntN(300)) * int64(time.Millisecond)
	if g.rng.IntN(500) == 0 {
		g.ts += int64(700 * time.Second)
	}
	key := []byte(fmt.Sprintf("k%d", g.rng.IntN(40)))
	var data []byte
	session, cid, seq := false, uint64(0), uint64(0)
	if g.rng.IntN(2) == 0 {
		session = true
		cid = g.cids[g.rng.IntN(len(g.cids))]
		switch x := g.rng.IntN(10); {
		case x < 6 || len(g.sent[cid]) == 0:
			g.seqs[cid] += uint64(1 + g.rng.IntN(2))
			seq = g.seqs[cid]
			g.sent[cid] = append(g.sent[cid], seq)
		default:
			s := g.sent[cid]
			seq = s[g.rng.IntN(len(s))] // a retry, maybe of an old write
		}
	}
	cond, exp := g.rng.IntN(4) == 0, uint64(g.rng.IntN(4))
	switch g.rng.IntN(6) {
	case 0:
		data = EncodeDelete(key, cond, exp, session, cid, seq)
	case 1:
		data = encodeTick()
	default:
		ttl := uint64(0)
		if g.rng.IntN(3) == 0 {
			ttl = uint64(1 + g.rng.IntN(5000))
		}
		data = EncodePut(key, bytes.Repeat([]byte{byte(g.idx)}, g.rng.IntN(64)), cond, exp, ttl, session, cid, seq)
	}
	stamp(data, g.ts)
	return raft.Entry{Index: g.idx, Term: 1, Type: raft.EntryNormal, Data: data}
}

func dumpEngine(e *engine.Engine) []engine.Mutation {
	cur := e.BeginSnapshot()
	defer cur.Close()
	var out []engine.Mutation
	for {
		ms, done := cur.Next(100)
		out = append(out, ms...)
		if done {
			return out
		}
	}
}

func sessionDump(ss *sessions) []string {
	var out []string
	for id, s := range ss.m {
		out = append(out, fmt.Sprintf("%d %d %d %v", id, s.last, s.highest, s.results))
	}
	sort.Strings(out)
	return out
}

// TestFSMDeterministic: two state machines applying the same entries give
// the same outcomes and end in the same state, and a snapshot taken midway
// while writes go on restores exactly the state at its index.
func TestFSMDeterministic(t *testing.T) {
	for seed := uint64(1); seed <= 5; seed++ {
		g := newGen(seed)
		a := newFSM(engine.New(1<<16), []string{"n1"})
		b := newFSM(engine.New(1<<16), []string{"n1"})
		var ents []raft.Entry
		var snap *bytes.Buffer
		var snapMetaIdx uint64
		var snapWant []engine.Mutation
		var snapSess []string
		for i := 0; i < 20000; i++ {
			e := g.next()
			ents = append(ents, e)
			oa, ha := a.apply(&e)
			ob, hb := b.apply(&e)
			if oa != ob || ha != hb {
				t.Fatalf("seed %d entry %d: %+v vs %+v", seed, i, oa, ob)
			}
			if i == 10000 {
				// A snapshot of a, written while a keeps applying.
				snapMetaIdx = a.applied
				snapWant = dumpEngine(a.eng)
				snapSess = sessionDump(a.sess)
				dir := t.TempDir()
				cur := a.eng.BeginSnapshot()
				meta := snapMeta{Index: a.applied, Term: 1, Clock: a.clock.Load(), Voters: a.voters}
				sess := a.sess.clone()
				done := make(chan string)
				go func() {
					p, _, err := writeSnapshot(dir, meta, sess, cur, renameSnapshot)
					if err != nil {
						t.Error(err)
					}
					done <- p
				}()
				for j := 0; j < 300; j++ {
					e := g.next()
					ents = append(ents, e)
					a.apply(&e)
					b.apply(&e)
				}
				path := <-done
				cur.Close()
				data, _ := os.ReadFile(path)
				snap = bytes.NewBuffer(data)
				i += 300
			}
		}
		if !reflect.DeepEqual(dumpEngine(a.eng), dumpEngine(b.eng)) ||
			!reflect.DeepEqual(sessionDump(a.sess), sessionDump(b.sess)) {
			t.Fatalf("seed %d: states differ", seed)
		}
		// Restore the snapshot, then replay the rest: same final state.
		dir := t.TempDir()
		path := dir + "/" + snapName(snapMetaIdx)
		os.WriteFile(path, snap.Bytes(), 0o644)
		c := newFSM(engine.New(1<<16), nil)
		meta, err := readSnapshot(path, func(m snapMeta, ss *sessions) {
			c.sess, c.voters = ss, m.Voters
			c.clock.Store(m.Clock)
		}, func(m *engine.Mutation) { c.eng.Load(m, 0) })
		if err != nil || meta.Index != snapMetaIdx {
			t.Fatalf("read snapshot: %v %d", err, meta.Index)
		}
		c.eng.SortTombQueue()
		if got := dumpEngine(c.eng); !reflect.DeepEqual(got, snapWant) {
			t.Fatalf("seed %d: snapshot holds %d keys, state had %d", seed, len(got), len(snapWant))
		}
		if !reflect.DeepEqual(sessionDump(c.sess), snapSess) {
			t.Fatalf("seed %d: snapshot sessions differ", seed)
		}
		for i := range ents {
			if ents[i].Index > meta.Index {
				c.apply(&ents[i])
			}
		}
		if !reflect.DeepEqual(dumpEngine(c.eng), dumpEngine(a.eng)) {
			t.Fatalf("seed %d: snapshot + replay differs from the original", seed)
		}
	}
}

func TestSessions(t *testing.T) {
	f := newFSM(engine.New(1<<20), nil)
	idx := uint64(0)
	ts := int64(1e18)
	put := func(key string, val string, cond bool, exp uint64, cid, seq uint64) Outcome {
		idx++
		d := EncodePut([]byte(key), []byte(val), cond, exp, 0, cid != 0, cid, seq)
		stamp(d, ts)
		o, _ := f.apply(&raft.Entry{Index: idx, Term: 1, Data: d})
		return o
	}
	if o := put("a", "1", false, 0, 7, 1); o.Kind != Done || o.Version != 1 {
		t.Fatal(o)
	}
	if o := put("a", "2", false, 0, 7, 1); o.Kind != Done || o.Version != 1 {
		t.Fatalf("repeat: %+v", o)
	}
	if v, _, _, _ := f.eng.Get([]byte("a")); v != 1 {
		t.Fatal("the repeat took effect")
	}
	if o := put("a", "3", true, 9, 7, 2); o.Result != engine.VersionMismatch {
		t.Fatal(o)
	}
	if o := put("a", "3", false, 0, 7, 2); o.Result != engine.VersionMismatch {
		t.Fatalf("recorded error not returned: %+v", o)
	}
	// Seqs 4..1500: seq 3 was never executed; the 1024 highest results are kept.
	for s := uint64(4); s <= 1500; s++ {
		put("b", "x", false, 0, 7, s)
	}
	if o := put("a", "z", false, 0, 7, 3); o.Kind != SessionExpired {
		t.Fatalf("never-executed old seq: %+v", o)
	}
	if o := put("a", "z", false, 0, 7, 2); o.Kind != SessionExpired {
		t.Fatalf("dropped result: %+v", o)
	}
	if o := put("b", "z", false, 0, 7, 1500-1023); o.Kind != Done || o.Version != 1500-1023-3 {
		t.Fatalf("oldest retained result: %+v", o)
	}
	// 610 s later the client is forgotten: the same seq is a new write.
	ts += int64(610 * time.Second)
	if o := put("a", "new", false, 0, 7, 1); o.Kind != Done || o.Version != 2 {
		t.Fatalf("forgotten client: %+v", o)
	}
}

// TestSingleNodeRecovery runs a one-member cluster, writes, takes a
// snapshot, writes more, stops, and recovers everything.
func TestSingleNodeRecovery(t *testing.T) {
	dir := t.TempDir()
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close()
	open := func() *Node {
		n, err := Open(Config{Self: "n1", Nodes: []NodeInfo{{Name: "n1", KV: "kv", Admin: "adm", Peer: addr}},
			Members: []string{"n1"}, DataDir: dir, Sync: true, Engine: engine.New(1 << 30), Log: nopLog{},
			Hooks: Hooks{Fatal: func(ev string, err error) { panic(fmt.Sprint(ev, err)) }}})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Start(); err != nil {
			t.Fatal(err)
		}
		end := time.Now().Add(5 * time.Second)
		for n.Status().Role != raft.RoleLeader {
			if time.Now().After(end) {
				t.Fatal("no leader")
			}
			time.Sleep(time.Millisecond)
		}
		return n
	}
	write := func(n *Node, key string, val string) Outcome {
		ch := make(chan Outcome, 1)
		n.Write(EncodePut([]byte(key), []byte(val), false, 0, 0, false, 0, 0), func(o Outcome) { ch <- o })
		return <-ch
	}
	n := open()
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if o := write(n, fmt.Sprintf("k%d", i%50), fmt.Sprint(i)); o.Kind != Done {
				t.Error(o)
			}
		}(i)
	}
	wg.Wait()
	if _, err := n.Snapshot(true); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		write(n, fmt.Sprintf("k%d", i), "final")
	}
	ch := make(chan Outcome, 1)
	n.Read(func(o Outcome) { ch <- o })
	if o := <-ch; o.Kind != Done {
		t.Fatal(o)
	}
	applied := n.Applied()
	n.Stop()
	n = open()
	defer n.Stop()
	// Entries committed after the batch that holds them was written become
	// known as committed again once the leader commits in its new term.
	n.Read(func(o Outcome) { ch <- o })
	if o := <-ch; o.Kind != Done {
		t.Fatal(o)
	}
	if n.Applied() < applied {
		t.Fatalf("recovered to %d, had applied %d", n.Applied(), applied)
	}
	for i := 0; i < 50; i++ {
		v, val, res, _ := n.eng.Get([]byte(fmt.Sprintf("k%d", i)))
		if res != engine.OK || string(val) != "final" || v != 5 {
			t.Fatalf("k%d: %v %q %v", i, v, val, res)
		}
	}
}

// TestCatchUpFromLog: a member added to a cluster whose leader keeps only the
// latest entries in memory is served from the leader's log, a read of the log
// at a time, and ends with the leader's state.
func TestCatchUpFromLog(t *testing.T) {
	names := []string{"n1", "n2", "n3", "n4"}
	var infos []NodeInfo
	for _, name := range names {
		ln, _ := net.Listen("tcp", "127.0.0.1:0")
		infos = append(infos, NodeInfo{Name: name, KV: name + "-kv", Admin: name + "-adm", Peer: ln.Addr().String()})
		ln.Close()
	}
	nodes := map[string]*Node{}
	for _, name := range names {
		n, err := Open(Config{Self: name, Nodes: infos, Members: names[:3], DataDir: t.TempDir(), Engine: engine.New(1 << 30),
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
	// 4.5 MB of writes, 70 times the latest entries the leader keeps in memory.
	var wg sync.WaitGroup
	sem := make(chan struct{}, 32)
	for i := 0; i < 3000; i++ {
		wg.Add(1)
		sem <- struct{}{}
		val := bytes.Repeat([]byte{byte(i)}, 1500)
		leader.Write(EncodePut([]byte(fmt.Sprintf("k%d", i%700)), val, false, 0, 0, false, 0, 0), func(o Outcome) {
			if o.Kind != Done {
				t.Error(o)
			}
			<-sem
			wg.Done()
		})
	}
	wg.Wait()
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
	if n4.SnapshotIndex() != 0 || leader.SnapshotIndex() != 0 {
		t.Fatal("a snapshot was taken: n4 was not served from the log")
	}
	if got, want := dumpEngine(n4.eng), dumpEngine(leader.eng); !reflect.DeepEqual(got, want) {
		t.Fatalf("n4 holds %d keys, the leader %d", len(got), len(want))
	}
	if r := n4.Status().Role; r != raft.RoleFollower {
		t.Fatalf("n4 has role %d", r)
	}
}

// TestPeerDelivers: frames of every size reach the peer whole and in order,
// whether they go out alone or in a batch, and big ones are recycled.
func TestPeerDelivers(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	got := make(chan []byte, 1000)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		br := bufio.NewReader(c)
		if kind, p, err := readFrame(br); err != nil || kind != frameHello || string(p) != "n1" {
			t.Errorf("hello: %d %q %v", kind, p, err)
			return
		}
		for {
			kind, p, err := readFrame(br)
			if err != nil {
				return
			}
			if kind != frameRaft {
				t.Errorf("frame kind %d", kind)
			}
			got <- p
		}
	}()
	stopc := make(chan struct{})
	defer close(stopc)
	p := newPeer("n2", ln.Addr().String(), frame(frameHello, []byte("n1")), stopc)
	rng := rand.New(rand.NewPCG(3, 3))
	var want [][]byte
	for i := 0; i < 150; i++ {
		size := 1 + rng.IntN(200)
		if i%10 == 0 {
			size = bigFrame + rng.IntN(2<<20)
		}
		payload := make([]byte, size)
		for k := range payload {
			payload[k] = byte(i + k)
		}
		want = append(want, payload)
		p.send(frame(frameRaft, payload))
		if i%25 == 0 {
			time.Sleep(20 * time.Millisecond) // some frames go out alone
		}
	}
	for i, w := range want {
		select {
		case g := <-got:
			if !bytes.Equal(g, w) {
				t.Fatalf("frame %d: %d bytes, want %d (or damaged)", i, len(g), len(w))
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("frame %d never arrived", i)
		}
	}
}

// TestSnapRoom: writes wait while a snapshot keeps more than a quarter of the
// capacity alive in replaced values, and go on when the snapshot has read them.
func TestSnapRoom(t *testing.T) {
	eng := engine.New(4 << 20) // a quarter: 1 MiB
	n := &Node{eng: eng, stopc: make(chan struct{})}
	val := bytes.Repeat([]byte("v"), 200<<10)
	for i := 0; i < 10; i++ {
		eng.Put([]byte(fmt.Sprintf("k%d", i)), val, false, 0, 0)
	}
	done := func() chan struct{} {
		ch := make(chan struct{})
		go func() { n.snapRoom(); close(ch) }()
		return ch
	}
	cur := eng.BeginSnapshot()
	for i := 0; i < 4; i++ { // 800 KiB pinned: room
		eng.Put([]byte(fmt.Sprintf("k%d", 9-i)), val, false, 0, 0)
	}
	select {
	case <-done():
	case <-time.After(5 * time.Second):
		t.Fatal("a write waited with room left")
	}
	for i := 0; i < 2; i++ { // 1.2 MiB pinned: no room
		eng.Put([]byte(fmt.Sprintf("k%d", i)), val, false, 0, 0)
	}
	if eng.SnapPinned() <= 1<<20 {
		t.Fatalf("pinned %d", eng.SnapPinned())
	}
	ch := done()
	select {
	case <-ch:
		t.Fatal("a write did not wait for the snapshot")
	case <-time.After(100 * time.Millisecond):
	}
	cur.Next(1000) // the snapshot reads everything: nothing is pinned
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("the write still waits after the snapshot read the values")
	}
	cur.Close()
	// A stopping node does not hold writes.
	cur = eng.BeginSnapshot()
	for i := 0; i < 10; i++ {
		eng.Put([]byte(fmt.Sprintf("k%d", i)), val, false, 0, 0)
	}
	ch = done()
	close(n.stopc)
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("a write waited on a stopped node")
	}
	cur.Close()
}

type nopLog struct{}

func (nopLog) Info(string, ...any)  {}
func (nopLog) Warn(string, ...any)  {}
func (nopLog) Error(string, ...any) {}
