// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package server

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"kvref"
	"kvref/internal/engine"
	"kvref/internal/persist"
	"kvref/internal/proto"
	"kvref/internal/replica"
)

// The tests of the crash-recovery path run a real server on a loopback port over a log whose durability the test
// controls: writes are numbered as they are executed and become durable only when the test says so. That makes
// "the reader goes on while a response waits" and "nothing is released early" exact statements.

// fakeLog stands in for the write-ahead log.
type fakeLog struct {
	mu   sync.Mutex
	cond *sync.Cond
	last uint64 // the last LSN handed out
	err  error  // the volume refuses writes
	dur  atomic.Uint64
}

func newFakeLog() *fakeLog {
	l := &fakeLog{}
	l.cond = sync.NewCond(&l.mu)
	return l
}

// append is the engine's LogFunc.
func (l *fakeLog) append(m *engine.Mutation) (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return 0, l.err
	}
	l.last++
	return l.last, nil
}

// wait is Config.Durable.
func (l *fakeLog) wait(lsn uint64) {
	l.mu.Lock()
	for l.dur.Load() < lsn {
		l.cond.Wait()
	}
	l.mu.Unlock()
}

// durableLSN is Config.DurableLSN.
func (l *fakeLog) durableLSN() uint64 { return l.dur.Load() }

// advance makes every LSN up to lsn durable.
func (l *fakeLog) advance(lsn uint64) {
	l.mu.Lock()
	if lsn > l.dur.Load() {
		l.dur.Store(lsn)
	}
	l.cond.Broadcast()
	l.mu.Unlock()
}

func (l *fakeLog) lastLSN() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.last
}

func (l *fakeLog) refuse(err error) {
	l.mu.Lock()
	l.err = err
	l.mu.Unlock()
}

type testServer struct {
	*Server
	t    *testing.T
	eng  *engine.Engine
	log  *fakeLog
	sc   *proto.Schema
	addr string
}

// startServer runs a server of a crash-recovery task over a frozen log; mod may change its configuration.
func startServer(t *testing.T, mod ...func(*Config)) *testServer {
	t.Helper()
	return startServerCap(t, 1<<30, mod...)
}

// startServerCap is startServer for a store with the given capacity budget.
func startServerCap(t *testing.T, capacity int64, mod ...func(*Config)) *testServer {
	t.Helper()
	sc, err := proto.Load(kvref.KVPJSON)
	if err != nil {
		t.Fatal(err)
	}
	log := newFakeLog()
	eng := engine.New(capacity)
	eng.SetLog(log.append)
	cfg := Config{Schema: sc, Engine: eng, Metrics: NewMetrics("kv_", "op", "code", 3), ServerName: "test",
		Log: NewLogger("kv", "test"), Durable: log.wait, DurableLSN: log.durableLSN, LastLSN: log.lastLSN}
	for _, m := range mod {
		m(&cfg)
	}
	s := New(cfg)
	if err := s.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	go s.Serve()
	ts := &testServer{Server: s, t: t, eng: eng, log: log, sc: sc, addr: s.ln.Addr().String()}
	t.Cleanup(func() {
		s.draining.Store(true)
		s.ln.Close()
		log.advance(log.lastLSN()) // what is held can be released, so that the connections finish
	})
	return ts
}

// executed waits until n writes have been executed: what another connection sends next must come after them.
func (ts *testServer) executed(n uint64) {
	ts.t.Helper()
	eventually(ts.t, "the writes are executed", func() bool { return ts.log.lastLSN() >= n })
}

// budgetFree is what is left of the budget for writes that are not durable yet.
func (ts *testServer) budgetFree() int {
	b := ts.writes
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.free
}

// autoAdvance makes every write durable as soon as it has been executed, until stop is called.
func (ts *testServer) autoAdvance() (stop func()) {
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			case <-time.After(time.Millisecond):
				ts.log.advance(ts.log.lastLSN())
			}
		}
	}()
	return func() { close(done); wg.Wait() }
}

// settle returns the value of f once it has not changed for quiet.
func settle(t *testing.T, quiet time.Duration, f func() uint64) uint64 {
	t.Helper()
	last, since, deadline := f(), time.Now(), time.Now().Add(30*time.Second)
	for time.Since(since) < quiet {
		time.Sleep(5 * time.Millisecond)
		if v := f(); v != last {
			last, since = v, time.Now()
		}
		if time.Now().After(deadline) {
			t.Fatal("the value does not settle")
		}
	}
	return last
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for: %s", what)
		}
	}
}

type reply struct {
	rid      uint64
	status   int    // proto.StOK, ...
	version  uint64 // GET, PUT and DELETE answered OK
	value    []byte // GET answered OK, if it is small
	valueLen int
	entries  int    // SCAN answered OK
	live     uint64 // STATS answered OK
	used     uint64
}

func (r reply) String() string {
	return fmt.Sprintf("{rid %d %s version %d value %q (%d bytes) entries %d}", r.rid, proto.StatusNames[r.status],
		r.version, r.value, r.valueLen, r.entries)
}

type testClient struct {
	t       *testing.T
	sc      *proto.Schema
	nc      net.Conn
	br      *bufio.Reader
	rid     uint64
	replies chan reply
	err     error // why replies was closed
}

// connect opens a connection without reading from it; rcvbuf, if set, limits what the kernel keeps for it.
func (ts *testServer) connect(rcvbuf int) *testClient {
	ts.t.Helper()
	d := net.Dialer{}
	if rcvbuf > 0 {
		d.Control = func(network, address string, rc syscall.RawConn) error {
			var serr error
			if err := rc.Control(func(fd uintptr) {
				serr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, rcvbuf)
			}); err != nil {
				return err
			}
			return serr
		}
	}
	nc, err := d.Dial("tcp", ts.addr)
	if err != nil {
		ts.t.Fatal(err)
	}
	ts.t.Cleanup(func() { nc.Close() })
	return &testClient{t: ts.t, sc: ts.sc, nc: nc, br: bufio.NewReaderSize(nc, 64<<10)}
}

// dial opens a connection, completes HELLO and reads the responses in the background.
func (ts *testServer) dial() *testClient {
	ts.t.Helper()
	c := ts.paused(0)
	c.resume()
	return c
}

// paused opens a connection and completes HELLO, but does not read the responses that follow until resume.
func (ts *testServer) paused(rcvbuf int) *testClient {
	ts.t.Helper()
	c := ts.connect(rcvbuf)
	c.hello()
	return c
}

// hello completes the HELLO exchange; the responses that follow are not read until resume.
func (c *testClient) hello() {
	c.t.Helper()
	rid, f := c.req(proto.OpHello, 0, func(w *proto.Writer) {
		w.U8(1)
		w.U8(1)
		w.U64(c.sc.CapMask)
		w.Bytes([]byte("test"))
	})
	c.send(f)
	r, err := c.readReply()
	if err != nil || r.rid != rid || r.status != proto.StOK {
		c.t.Fatalf("HELLO: %v, %v", r, err)
	}
}

// serve runs a connection of the server over nc, as the accept loop does, and returns the client side of nc as
// a client that has not said HELLO. With a net.Pipe, which holds nothing, whatever the server has written and the
// client has not read is exactly what the server still holds.
func (ts *testServer) serve() *testClient {
	ts.t.Helper()
	sc, cc := net.Pipe()
	ts.t.Cleanup(func() { cc.Close() })
	c := &conn{s: ts.Server, nc: sc}
	ts.cfg.Metrics.connections.Add(1)
	ts.mu.Lock()
	ts.conns[c] = struct{}{}
	ts.wg.Add(1)
	ts.mu.Unlock()
	go c.run()
	return &testClient{t: ts.t, sc: ts.sc, nc: cc, br: bufio.NewReaderSize(cc, 64<<10)}
}

// resume starts reading the responses.
func (c *testClient) resume() {
	c.replies = make(chan reply, 1<<14)
	go func() {
		defer close(c.replies)
		for {
			r, err := c.readReply()
			if err != nil {
				c.err = err
				return
			}
			c.replies <- r
		}
	}()
}

func (c *testClient) readReply() (reply, error) {
	var hdr [4 + proto.HeaderBytes]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return reply{}, err
	}
	body := make([]byte, c.sc.PayloadLen(binary.BigEndian.Uint32(hdr[:4]))-proto.HeaderBytes)
	if _, err := io.ReadFull(c.br, body); err != nil {
		return reply{}, err
	}
	r := reply{rid: binary.BigEndian.Uint64(hdr[10:]), status: -1}
	code := binary.BigEndian.Uint16(body)
	for st := 0; st < proto.NumStatuses; st++ {
		if c.sc.HasStatus[st] && c.sc.StatusCode[st] == code {
			r.status = st
		}
	}
	if r.status != proto.StOK {
		return r, nil
	}
	rd := &proto.Reader{B: body[2:]}
	switch c.sc.OpByCode[hdr[7]&^c.sc.RespBit] {
	case proto.OpGet:
		r.version = rd.U64()
		v := rd.Bytes()
		r.valueLen = len(v)
		if len(v) <= 4096 {
			r.value = v
		}
	case proto.OpPut, proto.OpDelete:
		r.version = rd.U64()
	case proto.OpScan:
		r.entries = int(rd.U32())
	case proto.OpStats:
		r.live, r.used = rd.U64(), rd.U64()
	}
	return r, nil
}

// req builds a request frame with a fresh RequestId.
func (c *testClient) req(op int, flags uint16, body func(w *proto.Writer)) (uint64, []byte) {
	c.rid++
	var w proto.Writer
	start := c.sc.BeginFrame(&w, c.sc.CodeByOp[op], c.rid)
	binary.BigEndian.PutUint16(w.B[start+8:], flags)
	if body != nil {
		body(&w)
	}
	c.sc.EndFrame(&w, start, 0)
	return c.rid, w.B
}

func (c *testClient) putFrame(key string, val []byte, cond bool, expected uint64) (uint64, []byte) {
	var flags uint16
	if cond {
		flags = c.sc.FlagMasks[proto.OpPut]["CONDITIONAL"]
	}
	return c.req(proto.OpPut, flags, func(w *proto.Writer) {
		w.Str(key)
		w.Bytes(val)
		if cond {
			w.U64(expected)
		}
	})
}

func (c *testClient) getFrame(key string) (uint64, []byte) {
	return c.req(proto.OpGet, 0, func(w *proto.Writer) { w.Str(key) })
}

func (c *testClient) delFrame(key string) (uint64, []byte) {
	return c.req(proto.OpDelete, 0, func(w *proto.Writer) { w.Str(key) })
}

func (c *testClient) scanFrame(start, end string, limit uint32) (uint64, []byte) {
	return c.req(proto.OpScan, 0, func(w *proto.Writer) {
		w.Str(start)
		w.Str(end)
		w.U32(limit)
		w.Bytes(nil)
	})
}

func (c *testClient) send(frame []byte) {
	c.t.Helper()
	if _, err := c.nc.Write(frame); err != nil {
		c.t.Fatalf("send: %v", err)
	}
}

func (c *testClient) do(rid uint64, frame []byte) uint64 {
	c.t.Helper()
	c.send(frame)
	return rid
}

func (c *testClient) put(key, val string) uint64 {
	c.t.Helper()
	return c.do(c.putFrame(key, []byte(val), false, 0))
}
func (c *testClient) putIf(key, val string, expected uint64) uint64 {
	c.t.Helper()
	return c.do(c.putFrame(key, []byte(val), true, expected))
}
func (c *testClient) get(key string) uint64 { c.t.Helper(); return c.do(c.getFrame(key)) }
func (c *testClient) del(key string) uint64 { c.t.Helper(); return c.do(c.delFrame(key)) }
func (c *testClient) scan(start, end string) uint64 {
	c.t.Helper()
	return c.do(c.scanFrame(start, end, 10))
}
func (c *testClient) ping() uint64 {
	c.t.Helper()
	return c.do(c.req(proto.OpPing, 0, nil))
}
func (c *testClient) stats() uint64 {
	c.t.Helper()
	return c.do(c.req(proto.OpStats, 0, nil))
}

// next waits for a reply; ok is false if the connection closed instead.
func (c *testClient) next(d time.Duration) (r reply, ok bool) {
	c.t.Helper()
	select {
	case r, ok = <-c.replies:
		return r, ok
	case <-time.After(d):
		c.t.Fatalf("no reply within %v", d)
		return
	}
}

// expect waits for exactly the replies to the given requests, in any order.
func (c *testClient) expect(rids ...uint64) map[uint64]reply {
	c.t.Helper()
	want := map[uint64]bool{}
	for _, id := range rids {
		want[id] = true
	}
	got := map[uint64]reply{}
	for len(got) < len(rids) {
		r, ok := c.next(5 * time.Second)
		if !ok {
			c.t.Fatalf("connection closed (%v) with %d replies missing", c.err, len(rids)-len(got))
		}
		if !want[r.rid] {
			c.t.Fatalf("unexpected reply %v", r)
		}
		if _, dup := got[r.rid]; dup {
			c.t.Fatalf("second reply to request %d", r.rid)
		}
		got[r.rid] = r
	}
	return got
}

// silent checks that nothing arrives for d.
func (c *testClient) silent(d time.Duration) {
	c.t.Helper()
	select {
	case r, ok := <-c.replies:
		if ok {
			c.t.Fatalf("unexpected reply %v", r)
		}
		c.t.Fatalf("connection closed: %v", c.err)
	case <-time.After(d):
	}
}

// closed checks that the server closes the connection without further replies.
func (c *testClient) closed() {
	c.t.Helper()
	if r, ok := c.next(5 * time.Second); ok {
		c.t.Fatalf("unexpected reply %v", r)
	}
	if !errors.Is(c.err, io.EOF) {
		c.t.Fatalf("connection ended with %v, want EOF", c.err)
	}
}

func (r reply) is(status int, version uint64) bool { return r.status == status && r.version == version }

func mustBe(t *testing.T, r reply, status int, version uint64) {
	t.Helper()
	if !r.is(status, version) {
		t.Fatalf("got %v, want %s version %d", r, proto.StatusNames[status], version)
	}
}

const quiet = 100 * time.Millisecond // how long "nothing arrives" is watched

// TestReaderDoesNotWaitForTheLog: while a write waits for its fsync the connection goes on reading and executing,
// and answers whatever depends on nothing that is not durable.
func TestReaderDoesNotWaitForTheLog(t *testing.T) {
	ts := startServer(t)
	c := ts.dial()
	put := c.put("a", "v") // LSN 1; the log is frozen
	ping := c.ping()
	get := c.get("b") // an absent key depends on nothing
	// A request that is refused depends on nothing either.
	bad := c.do(c.req(proto.OpGet, 0, func(w *proto.Writer) { w.Bytes(nil) }))
	rs := c.expect(ping, get, bad)
	mustBe(t, rs[get], proto.StNotFound, 0)
	mustBe(t, rs[bad], proto.StBadRequest, 0)
	c.silent(quiet) // the PUT is not answered before its LSN is durable
	ts.log.advance(1)
	mustBe(t, c.expect(put)[put], proto.StOK, 1)
}

// TestStatsWaitsForWhatItCounts: STATS shows the live keys and used bytes of the whole store, writes that are not
// durable included. A crash could undo them, so the answer leaves when every write the log was handed before it
// was built is durable, on whichever connection, and not before; with nothing pending it is answered at once.
func TestStatsWaitsForWhatItCounts(t *testing.T) {
	ts := startServer(t)
	a, b := ts.dial(), ts.dial()
	st := b.stats()
	r := b.expect(st)[st] // nothing is pending
	if r.status != proto.StOK || r.live != 0 || r.used != 0 {
		t.Fatalf("STATS of an empty store: %v", r)
	}
	pa := a.put("k1", "v1") // LSN 1, used 4
	ts.executed(1)
	pb := b.put("k2", "v2") // LSN 2, used 8
	ts.executed(2)
	st = b.stats()
	same := a.stats()
	a.silent(quiet)
	b.silent(quiet)
	ts.log.advance(1)
	mustBe(t, a.expect(pa)[pa], proto.StOK, 1)
	b.silent(quiet) // LSN 2 is not durable
	ts.log.advance(2)
	rs := b.expect(pb, st)
	mustBe(t, rs[pb], proto.StOK, 1)
	if r := rs[st]; r.status != proto.StOK || r.live != 2 || r.used != 8 {
		t.Fatalf("STATS behind two writes: %v, want 2 keys and 8 bytes", r)
	}
	if r := a.expect(same)[same]; r.live != 2 || r.used != 8 {
		t.Fatalf("STATS on the other connection: %v", r)
	}
}

// TestCapacityNoSpaceWaitsForWhatItCounts: a PUT is refused for the capacity on the used bytes, which count writes
// that are not durable yet. A crash could undo those writes, and with them the reason for the answer, so NO_SPACE
// leaves when every write the log was handed before it is durable (kvp.md 1.7: the card's example with C = 100),
// on the connection of the write and on any other. With nothing pending it is answered at once.
func TestCapacityNoSpaceWaitsForWhatItCounts(t *testing.T) {
	ts := startServerCap(t, 100)
	a, b := ts.dial(), ts.dial()
	p1 := a.put("k1", string(bytes.Repeat([]byte("x"), 90))) // used 92; LSN 1, the log is frozen
	p2 := a.put("k2", string(bytes.Repeat([]byte("y"), 20))) // 92 + 22 > 100
	ts.executed(1)
	p3 := b.put("k3", string(bytes.Repeat([]byte("z"), 20))) // refused for the same reason, on another connection
	a.silent(quiet)
	b.silent(quiet)
	ts.log.advance(1)
	rs := a.expect(p1, p2)
	mustBe(t, rs[p1], proto.StOK, 1)
	mustBe(t, rs[p2], proto.StNoSpace, 0)
	mustBe(t, b.expect(p3)[p3], proto.StNoSpace, 0)

	p4 := b.put("k4", string(bytes.Repeat([]byte("w"), 20))) // everything is durable now
	mustBe(t, b.expect(p4)[p4], proto.StNoSpace, 0)
	if n := ts.log.lastLSN(); n != 1 {
		t.Fatalf("%d writes reached the log, want 1: a refused write has no effect", n)
	}
}

// TestNewRefusesAnIncompleteLog: a server that waits for a log needs all three functions to ask it things; a
// configuration without one would fail on its first response, so New refuses it.
func TestNewRefusesAnIncompleteLog(t *testing.T) {
	wait, lsn := func(uint64) {}, func() uint64 { return 0 }
	for name, cfg := range map[string]Config{
		"no DurableLSN": {Durable: wait, LastLSN: lsn},
		"no LastLSN":    {Durable: wait, DurableLSN: lsn},
		"neither":       {Durable: wait},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: New accepted the configuration", name)
				}
			}()
			New(cfg)
		}()
	}
	New(Config{Durable: wait, DurableLSN: lsn, LastLSN: lsn}) // complete
	New(Config{})                                             // no log
	New(Config{Durable: wait, Cluster: fakeCluster{}})        // a cluster does not wait for the log here
}

// TestResponsesAreReleasedByLSN: a response leaves when its own LSN is durable, not before, and not later because
// an earlier request of the connection still waits.
func TestResponsesAreReleasedByLSN(t *testing.T) {
	ts := startServer(t)
	c := ts.dial()
	p1, p2 := c.put("k1", "v"), c.put("k2", "v") // LSN 1, 2
	c.silent(quiet)
	ts.log.advance(1)
	mustBe(t, c.expect(p1)[p1], proto.StOK, 1)
	c.silent(quiet) // LSN 2 is not durable
	ts.log.advance(2)
	mustBe(t, c.expect(p2)[p2], proto.StOK, 1)

	p3 := c.put("k3", "v") // LSN 3
	g1 := c.get("k1")      // LSN 1: durable, so it overtakes the PUT
	mustBe(t, c.expect(g1)[g1], proto.StOK, 1)
	c.silent(quiet)
	ts.log.advance(3)
	mustBe(t, c.expect(p3)[p3], proto.StOK, 1)
}

// TestReadsWaitForTheVersionTheyObserved: a GET or a SCAN that observed a write that is not durable waits for it,
// on whichever connection, and only for it.
func TestReadsWaitForTheVersionTheyObserved(t *testing.T) {
	ts := startServer(t)
	a, b := ts.dial(), ts.dial()
	pj := a.put("j", "1")
	ts.log.advance(1)
	a.expect(pj)
	pk := a.put("k", "2") // LSN 2
	ts.executed(2)

	gj := b.get("j")       // durable
	sj := b.scan("j", "k") // [j, k) holds only j
	gk := b.get("k")       // not durable
	sk := b.scan("j", "l") // holds k
	gn := b.get("nothing") // absent
	rs := b.expect(gj, sj, gn)
	if rs[gj].version != 1 || string(rs[gj].value) != "1" || rs[sj].entries != 1 {
		t.Fatalf("durable reads: %v %v", rs[gj], rs[sj])
	}
	b.silent(quiet)
	ts.log.advance(2)
	rs = b.expect(gk, sk)
	if rs[gk].version != 1 || string(rs[gk].value) != "2" || rs[sk].entries != 2 {
		t.Fatalf("reads of the new version: %v %v", rs[gk], rs[sk])
	}
	mustBe(t, a.expect(pk)[pk], proto.StOK, 1)
}

// TestFailedWritesWaitForTheStateTheyObserved: VERSION_MISMATCH and NOT_FOUND show what an earlier write left, so
// they wait for it as well. A write that failed gives its budget back at once.
func TestFailedWritesWaitForTheStateTheyObserved(t *testing.T) {
	ts := startServer(t)
	a, b := ts.dial(), ts.dial()
	pa := a.put("k", "v") // LSN 1
	ts.executed(1)
	bm := b.putIf("k", "w", 0)
	b.silent(quiet)
	if got, want := ts.budgetFree(), maxWriteBytes-(len("k")+len("v")+128); got != want {
		t.Fatalf("budget %d, want %d: only the PUT that is not durable holds any", got, want)
	}
	ts.log.advance(1)
	mustBe(t, a.expect(pa)[pa], proto.StOK, 1)
	mustBe(t, b.expect(bm)[bm], proto.StVersionMismatch, 0)
	eventually(t, "the budget is returned", func() bool { return ts.budgetFree() == maxWriteBytes })

	da := a.del("k") // LSN 2
	ts.executed(2)
	nf := b.del("k") // a tombstone: NOT_FOUND, as of LSN 2
	gt := b.get("k")
	b.silent(quiet)
	ts.log.advance(2)
	mustBe(t, a.expect(da)[da], proto.StOK, 2)
	rs := b.expect(nf, gt)
	mustBe(t, rs[nf], proto.StNotFound, 0)
	mustBe(t, rs[gt], proto.StNotFound, 0)
}

// TestPipelineSeesItsOwnWrites: the reader executes the requests of a connection in order, so a GET behind a PUT
// observes it and waits for the same LSN; the responses that wait for one LSN leave in the order of the requests.
func TestPipelineSeesItsOwnWrites(t *testing.T) {
	ts := startServer(t)
	c := ts.dial()
	ids := []uint64{c.put("k", "v")}
	for i := 0; i < 8; i++ {
		ids = append(ids, c.get("k"))
	}
	c.silent(quiet)
	ts.log.advance(1)
	for i, id := range ids {
		r, _ := c.next(5 * time.Second)
		if r.rid != id {
			t.Fatalf("reply %d is to request %d, want %d", i, r.rid, id)
		}
		if i > 0 && (r.version != 1 || string(r.value) != "v") {
			t.Fatalf("GET behind its PUT: %v", r)
		}
	}
}

// TestInflightLimit: a connection has at most maxInflight responses that are not written, whatever the log does
// (REQ-F1-RES-003, REQ-F1-API-003); the others wait in the socket. Nothing is lost or refused meanwhile.
func TestInflightLimit(t *testing.T) {
	ts := startServer(t)
	c := ts.dial()
	const total = 3000
	ids := map[uint64]bool{}
	var frames []byte
	for i := 0; i < total; i++ {
		rid, f := c.putFrame(fmt.Sprintf("k%04d", i), []byte("v"), false, 0)
		ids[rid] = true
		frames = append(frames, f...)
	}
	go c.nc.Write(frames)
	if n := settle(t, 400*time.Millisecond, ts.log.lastLSN); n != maxInflight {
		t.Fatalf("%d writes executed while the log is frozen, want %d", n, maxInflight)
	}
	c.silent(quiet)
	defer ts.autoAdvance()()
	for len(ids) > 0 {
		r, ok := c.next(10 * time.Second)
		if !ok || !ids[r.rid] || r.status != proto.StOK {
			t.Fatalf("reply %v (open: %v), %d left", r, ok, len(ids))
		}
		delete(ids, r.rid)
	}
	ping := c.ping()
	mustBe(t, c.expect(ping)[ping], proto.StOK, 0)
	if n := ts.cfg.Metrics.requests[proto.OpPut][proto.StOK].Load(); n != total {
		t.Fatalf("%d PUT responses counted for %d requests", n, total)
	}
}

// TestBacklogLimit: a client that does not read stops the server from reading, is not disconnected, and is served
// again when it reads (REQ-F1-RES-003).
func TestBacklogLimit(t *testing.T) {
	ts := startServer(t)
	a := ts.dial()
	big := bytes.Repeat([]byte("x"), 1<<20)
	pb := a.do(a.putFrame("big", big, false, 0))
	ts.log.advance(1)
	a.expect(pb)

	c := ts.paused(64 << 10) // the kernel keeps little for a client that does not read
	const total = 200
	ids := map[uint64]bool{}
	var frames []byte
	for i := 0; i < total; i++ {
		rid, f := c.getFrame("big")
		ids[rid] = true
		frames = append(frames, f...)
	}
	// A PUT behind them is executed only if the server has read through all the GETs.
	rid, f := c.putFrame("marker", []byte("m"), false, 0)
	ids[rid] = true
	frames = append(frames, f...)
	c.send(frames)
	if n := settle(t, 500*time.Millisecond, ts.log.lastLSN); n != 1 {
		t.Fatalf("the PUT behind %d GETs of 1 MiB was executed (%d writes) while the client reads nothing", total, n)
	}
	c.resume()
	ts.executed(2) // the server reads on when the client does
	ts.log.advance(2)
	for len(ids) > 0 {
		r, ok := c.next(10 * time.Second)
		if !ok || !ids[r.rid] || r.status != proto.StOK || (r.rid != rid && r.valueLen != len(big)) {
			t.Fatalf("reply %v (open: %v), %d left", r, ok, len(ids))
		}
		delete(ids, r.rid)
	}
	ping := c.ping()
	mustBe(t, c.expect(ping)[ping], proto.StOK, 0)
}

// TestBacklogHeldBySlowReaderIsBounded: the server keeps a private copy of every response it holds for the log, so
// it stops reading a connection at 8 MiB of unwritten responses, half of what REQ-F1-RES-003 allows: a hundred
// connections of slow readers of large SCAN pages would otherwise hold more than REQ-F1-RES-002 leaves for them.
// A pipe takes nothing that is not read, so the unwritten responses are exactly the ones the server built.
func TestBacklogHeldBySlowReaderIsBounded(t *testing.T) {
	ts := startServer(t)
	a := ts.dial()
	big := bytes.Repeat([]byte("x"), 1<<20)
	pb := a.do(a.putFrame("big", big, false, 0))
	ts.log.advance(1)
	a.expect(pb)

	// A client that reads nothing sends the given number of GETs of 1 MiB and then a PUT, which is executed only if
	// the server has not stopped reading before it.
	slow := func(gets int) (*testClient, map[uint64]bool) {
		c := ts.serve()
		c.hello()
		ids := map[uint64]bool{}
		var frames []byte
		for i := 0; i < gets; i++ {
			rid, f := c.getFrame("big")
			ids[rid] = true
			frames = append(frames, f...)
		}
		rid, f := c.putFrame("marker", []byte("m"), false, 0)
		ids[rid] = true
		frames = append(frames, f...)
		go c.nc.Write(frames) // blocks while the server does not read
		return c, ids
	}
	slow(7) // 7 MiB are below the bound: the server goes on to the PUT
	ts.executed(2)
	c, ids := slow(8) // 8 MiB are the bound: the server stops before the PUT
	if n := settle(t, 500*time.Millisecond, ts.log.lastLSN); n != 2 {
		t.Fatalf("%d writes executed, want 2: the server read on behind 8 MiB of responses nobody has read", n)
	}
	c.resume()
	ts.executed(3) // it reads on when the client does
	ts.log.advance(3)
	for len(ids) > 0 {
		r, ok := c.next(10 * time.Second)
		if !ok || !ids[r.rid] || r.status != proto.StOK {
			t.Fatalf("reply %v (open: %v), %d left", r, ok, len(ids))
		}
		delete(ids, r.rid)
	}
}

// TestResponsesAreCountedWhenTheyLeave: observability.md counts a response, and the time it took from the request
// to the response handed to the socket, when it is sent. A write that waits for the log is not counted before it
// is durable, and its duration includes the wait; a response that waits for nothing is counted at once.
func TestResponsesAreCountedWhenTheyLeave(t *testing.T) {
	ts := startServer(t)
	c := ts.dial()
	m := ts.cfg.Metrics
	puts := func() (n, observed uint64) {
		for i := range m.duration[proto.OpPut].counts {
			observed += m.duration[proto.OpPut].counts[i].Load()
		}
		return m.requests[proto.OpPut][proto.StOK].Load(), observed
	}
	ping := c.ping()
	c.expect(ping)
	if n := m.requests[proto.OpPing][proto.StOK].Load(); n != 1 {
		t.Fatalf("%d PINGs counted, want 1", n)
	}
	put := c.put("k", "v") // LSN 1; the log is frozen
	ts.executed(1)
	c.silent(300 * time.Millisecond)
	if n, observed := puts(); n != 0 || observed != 0 {
		t.Fatalf("a PUT that has not been answered is counted: %d responses, %d durations", n, observed)
	}
	ts.log.advance(1)
	mustBe(t, c.expect(put)[put], proto.StOK, 1)
	if n, observed := puts(); n != 1 || observed != 1 {
		t.Fatalf("%d PUT responses and %d durations counted, want 1 and 1", n, observed)
	}
	if d := time.Duration(m.duration[proto.OpPut].sumNs.Load()); d < 300*time.Millisecond {
		t.Fatalf("the duration of the PUT is %v: it leaves out the wait for the log", d)
	}
}

// TestWriteBudget: the writes that are executed but not durable are bounded over all connections by
// maxWriteBytes, whatever the connections do (REQ-F1-RES-002), and the budget is whole again when they are durable.
func TestWriteBudget(t *testing.T) {
	ts := startServer(t)
	const conns, each = 8, 10
	val := bytes.Repeat([]byte("x"), 1<<20)
	held := len("k0") + len(val) + 128
	var clients []*testClient
	var ids [conns][]uint64
	for i := 0; i < conns; i++ {
		c := ts.dial()
		var frames []byte
		for j := 0; j < each; j++ {
			rid, f := c.putFrame(fmt.Sprintf("k%d", i), val, false, 0)
			ids[i] = append(ids[i], rid)
			frames = append(frames, f...)
		}
		go c.nc.Write(frames)
		clients = append(clients, c)
	}
	if n := settle(t, 500*time.Millisecond, ts.log.lastLSN); n != uint64(maxWriteBytes/held) {
		t.Fatalf("%d writes of %d bytes executed while the log is frozen, want %d", n, held, maxWriteBytes/held)
	}
	defer ts.autoAdvance()()
	for i, c := range clients {
		c.expect(ids[i]...)
	}
	eventually(t, "the budget is returned", func() bool { return ts.budgetFree() == maxWriteBytes })
}

// TestLogRefusesWrites: when the log has no room the write is answered NO_SPACE at once, with nothing to wait for
// and nothing held.
func TestLogRefusesWrites(t *testing.T) {
	ts := startServer(t)
	c := ts.dial()
	ts.log.refuse(errors.New("no space"))
	p, d := c.put("k", "v"), c.del("k")
	rs := c.expect(p, d)
	mustBe(t, rs[p], proto.StNoSpace, 0)
	mustBe(t, rs[d], proto.StNotFound, 0) // the key was never written: nothing to log
	eventually(t, "the budget is returned", func() bool { return ts.budgetFree() == maxWriteBytes })
	ts.log.refuse(nil)
	p = c.put("k", "v")
	ts.log.advance(1)
	mustBe(t, c.expect(p)[p], proto.StOK, 1)
}

// TestCloseAfterEOFAnswersEverything: a client that sends its requests and closes its side gets every response
// when the log has caught up, then the connection closes (the drain of a connection).
func TestCloseAfterEOFAnswersEverything(t *testing.T) {
	ts := startServer(t)
	c := ts.dial()
	var ids []uint64
	for i := 0; i < 100; i++ {
		ids = append(ids, c.put(fmt.Sprintf("k%d", i), "v"))
	}
	c.nc.(*net.TCPConn).CloseWrite()
	c.silent(200 * time.Millisecond)
	ts.log.advance(100)
	c.expect(ids...)
	c.closed()
}

func TestShutdownBeforeAcceptLoop(t *testing.T) {
	s := New(Config{})
	if err := s.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	s.Shutdown(time.Second)
	s.Serve()
	if s.Ready() {
		t.Fatal("a late accept loop restored readiness during shutdown")
	}
}

// TestShutdownAnswersPendingRequests: SIGTERM does not drop a response that waits for the log (REQ-F1-OPS-001).
func TestShutdownAnswersPendingRequests(t *testing.T) {
	ts := startServer(t)
	c := ts.dial()
	var ids []uint64
	for i := 0; i < 20; i++ {
		ids = append(ids, c.put(fmt.Sprintf("k%d", i), "v"))
	}
	ts.executed(20)
	done := make(chan struct{})
	go func() { ts.Shutdown(10 * time.Second); close(done) }()
	select {
	case <-done:
		t.Fatal("Shutdown returned while requests were unanswered")
	case <-time.After(1500 * time.Millisecond): // the connection has stopped reading by now
	}
	if ts.Ready() {
		t.Fatal("readiness stayed true while draining outstanding responses")
	}
	ts.log.advance(20)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown does not return")
	}
	c.expect(ids...)
	c.closed()
}

// TestResponseBeforeClose: the connections that the server closes get their last response first.
func TestResponseBeforeClose(t *testing.T) {
	ts := startServer(t)

	c := ts.connect(0) // the first frame is not HELLO
	c.resume()
	rid, f := c.req(proto.OpPing, 0, nil)
	c.send(f)
	mustBe(t, c.expect(rid)[rid], proto.StBadRequest, 0)
	c.closed()

	c = ts.connect(0) // no common version
	c.resume()
	rid, f = c.req(proto.OpHello, 0, func(w *proto.Writer) { w.U8(2); w.U8(3); w.U64(0); w.Bytes(nil) })
	c.send(f)
	mustBe(t, c.expect(rid)[rid], proto.StUnsupported, 0)
	c.closed()

	c = ts.dial() // a frame over 2 MiB: the response comes before the body is read
	c.rid = 76
	_, f = c.req(proto.OpPut, 0, nil)
	binary.BigEndian.PutUint32(f, ts.sc.LengthField(ts.sc.MaxFrame+1))
	c.send(f)
	mustBe(t, c.expect(77)[77], proto.StFrameTooLarge, 0)
	c.closed()
}

// TestIdleConnectionsAreNotHeld: a write that waits does not hold up other connections' HELLO, PING or reads.
func TestIdleConnectionsAreNotHeld(t *testing.T) {
	ts := startServer(t)
	a := ts.dial()
	a.put("k", "v") // LSN 1, frozen
	for i := 0; i < 20; i++ {
		c := ts.dial()
		ping := c.ping()
		c.expect(ping)
	}
}

// fakeCluster answers every operation at once.
type fakeCluster struct{}

func (fakeCluster) Leading() (bool, string) { return true, "" }
func (fakeCluster) ReadData(_ []byte, done func(replica.Outcome)) {
	go done(replica.Outcome{Kind: replica.Done, View: replica.ReadView{At: replica.LocalTime()}})
}
func (fakeCluster) Write(cmd []byte, done func(replica.Outcome)) {
	go done(replica.Outcome{Kind: replica.Done, Result: engine.OK, Version: 7})
}

// No tick can reach this engine. GET, SCAN and STATS should observe the
// same expiry, while the next replicated command still sees its own time.
func TestReplicatedReadsBeforeExpiryTick(t *testing.T) {
	ts := startServer(t, func(cfg *Config) { cfg.Cluster = fakeCluster{} })
	base := replica.LocalTime() - int64(time.Second)
	ts.eng.SetClock(func() int64 { return base })
	key := []byte("k")
	if _, res, _ := ts.eng.Put(key, []byte("old"), false, 0, 50); res != engine.OK {
		t.Fatal(res)
	}
	c := ts.dial()
	get, scan, stats := c.get("k"), c.scan("", ""), c.stats()
	rs := c.expect(get, scan, stats)
	mustBe(t, rs[get], proto.StNotFound, 0)
	mustBe(t, rs[scan], proto.StOK, 0)
	mustBe(t, rs[stats], proto.StOK, 0)
	if rs[scan].entries != 0 || rs[stats].live != 0 || rs[stats].used != 1 {
		t.Fatalf("expired value counted: scan %+v, stats %+v", rs[scan], rs[stats])
	}
	if _, res, _ := ts.eng.Put(key, []byte("live"), true, 1, 0); res != engine.OK {
		t.Fatal("the read changed the state seen by an earlier conditional write")
	}
	get, scan, stats = c.get("k"), c.scan("", ""), c.stats()
	rs = c.expect(get, scan, stats)
	mustBe(t, rs[get], proto.StOK, 2)
	if rs[scan].entries != 1 || rs[stats].live != 1 || rs[stats].used != 5 {
		t.Fatalf("obsolete expiry hid the replacement: scan %+v, stats %+v", rs[scan], rs[stats])
	}
}

// TestReplicatedTaskKeepsItsPath: with a cluster the log is not waited for in the server (the cluster answers
// when the write is applied), and the write budget is used as before.
func TestReplicatedTaskKeepsItsPath(t *testing.T) {
	ts := startServer(t, func(cfg *Config) { cfg.Cluster = fakeCluster{} })
	if ts.dur != nil {
		t.Fatal("a replicated task waits for the log in the server")
	}
	c := ts.dial()
	p, g, ping := c.put("k", "v"), c.get("k"), c.ping()
	rs := c.expect(p, g, ping)
	mustBe(t, rs[p], proto.StOK, 7)
	mustBe(t, rs[g], proto.StNotFound, 0)
	if n := ts.log.lastLSN(); n != 0 {
		t.Fatalf("the engine logged %d writes by itself", n)
	}
	eventually(t, "the budget is returned", func() bool { return ts.budgetFree() == maxWriteBytes })
}

// TestBacklogBoundByTask: a replicated task keeps the bound of REQ-F1-RES-003 as it was, 16 MiB; a crash-recovery
// task, which keeps a private copy of what it holds, stops reading earlier.
func TestBacklogBoundByTask(t *testing.T) {
	d3 := startServer(t)
	d4 := startServer(t, func(cfg *Config) { cfg.Cluster = fakeCluster{} })
	for _, tc := range []struct {
		name string
		ts   *testServer
		want int
	}{{"crash-recovery", d3, 8 << 20}, {"replicated", d4, 16 << 20}} {
		q := newOutQueue(&conn{s: tc.ts.Server})
		if q.limit != tc.want {
			t.Errorf("%s: the reader stops at %d bytes of unwritten responses, want %d", tc.name, q.limit, tc.want)
		}
		q.finish()
	}
}

// TestWithoutALogNothingWaits: a task without a log (F1-D1, F1-D2) writes its responses from the reader. It has no
// log to ask for the last LSN either: STATS and NO_SPACE would call a nil function if they did.
func TestWithoutALogNothingWaits(t *testing.T) {
	ts := startServerCap(t, 100, func(cfg *Config) { cfg.Durable, cfg.DurableLSN, cfg.LastLSN = nil, nil, nil })
	ts.eng.SetLog(nil)
	if ts.dur != nil {
		t.Fatal("a task without a log holds responses")
	}
	c := ts.dial()
	p, g := c.put("k", "v"), c.get("k")
	st, full := c.stats(), c.put("big", string(bytes.Repeat([]byte("x"), 200)))
	rs := c.expect(p, g, st, full)
	mustBe(t, rs[p], proto.StOK, 1)
	if rs[g].version != 1 || string(rs[g].value) != "v" {
		t.Fatalf("GET: %v", rs[g])
	}
	if r := rs[st]; r.status != proto.StOK || r.live != 1 || r.used != 2 {
		t.Fatalf("STATS: %v", r)
	}
	mustBe(t, rs[full], proto.StNoSpace, 0)
}

// TestWithTheRealLog: the server over the write-ahead log, as main wires it: pipelined writes and the reads behind
// them are answered once durable, across a segment rotation.
func TestWithTheRealLog(t *testing.T) {
	old := persist.SegmentBytes
	persist.SegmentBytes = 2 << 20
	t.Cleanup(func() { persist.SegmentBytes = old })
	eng := engine.New(1 << 30)
	store, err := persist.Open(t.TempDir(), true, eng, persist.Hooks{
		Fatal: func(event string, err error) { panic(fmt.Sprint("log failed: ", event, ": ", err)) }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	eng.SetLog(store.Append)
	ts := startServer(t, func(cfg *Config) {
		cfg.Engine = eng
		cfg.Durable, cfg.DurableLSN, cfg.LastLSN = store.WAL.WaitDurable, store.WAL.DurableLSN, store.WAL.LastLSN
	})
	const conns, each = 4, 750
	val := bytes.Repeat([]byte("x"), 1024)
	var wg sync.WaitGroup
	for i := 0; i < conns; i++ {
		c := ts.dial()
		var frames []byte
		puts, gets := map[uint64]bool{}, map[uint64]bool{}
		for j := 0; j < each; j++ {
			rid, f := c.putFrame(fmt.Sprintf("c%d/%04d", i, j), val, false, 0)
			puts[rid] = true
			frames = append(frames, f...)
			rid, f = c.getFrame(fmt.Sprintf("c%d/%04d", i, j))
			gets[rid] = true
			frames = append(frames, f...)
		}
		c.send(frames)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; n < 2*each; n++ {
				r, ok := <-c.replies
				switch {
				case !ok, r.status != proto.StOK, r.version != 1:
					t.Errorf("connection %d: reply %v (open: %v)", i, r, ok)
					return
				case puts[r.rid]:
					delete(puts, r.rid)
				case gets[r.rid] && r.valueLen == len(val):
					delete(gets, r.rid)
				default:
					t.Errorf("connection %d: unexpected reply %v", i, r)
					return
				}
			}
		}()
	}
	wg.Wait()
	if got := store.WAL.DurableLSN(); got < conns*each {
		t.Fatalf("durable LSN %d after %d acknowledged writes", got, conns*each)
	}
}
