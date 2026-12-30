// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package server

import (
	"sync"
	"time"

	"kvref/internal/engine"
	"kvref/internal/proto"
	"kvref/internal/replica"
)

// Replicated tasks (F1-D4): data operations complete out of order — a write
// when its log entry is applied, a read once it may run linearizably — so a
// connection gets a second goroutine that writes the responses. The reader
// decodes and validates requests exactly as before, answers what it can
// itself (HELLO, PING, STATS, validation errors, NOT_LEADER), and hands the
// rest to the cluster. Reads run when their turn to be written comes, so a
// client that stops reading holds no response bytes beyond one frame.

// Cluster is the replication layer (replica.Node).
type Cluster interface {
	Leading() (leader bool, hint string)
	ReadData(key []byte, done func(replica.Outcome))
	Write(cmd []byte, done func(replica.Outcome))
}

const (
	maxInflight = 1024     // requests on one connection whose response is not written yet
	maxBacklog  = 16 << 20 // their request bytes plus queued response bytes (REQ-F1-RES-003)
	// Bytes of client writes the replication layer holds at once, over all connections. A write
	// in flight exists several times (the log entry, the WAL batch, a message to every follower),
	// so the per-connection backlog alone would let pipelining writers hold several copies of
	// 16 MiB per connection on the leader (REQ-F1-RES-002).
	maxWriteBytes = 64 << 20
)

// writeBudget bounds the bytes of client writes proposed and not yet answered. A connection's
// reader waits for room, which backs up into the client's TCP stream.
type writeBudget struct {
	mu   sync.Mutex
	cond *sync.Cond
	free int
}

func newWriteBudget(n int) *writeBudget {
	b := &writeBudget{free: n}
	b.cond = sync.NewCond(&b.mu)
	return b
}

func (b *writeBudget) acquire(n int) {
	b.mu.Lock()
	for b.free < n {
		b.cond.Wait()
	}
	b.free -= n
	b.mu.Unlock()
}

func (b *writeBudget) release(n int) {
	b.mu.Lock()
	b.free += n
	b.cond.Broadcast()
	b.mu.Unlock()
}

type outItem struct {
	frame, extra []byte
	run          func(cw *conn) // builds the response when its turn comes
	cost         int
	req          bool // ends one request in flight
}

type outQueue struct {
	cw       *conn // the writer goroutine's view of the connection
	mu       sync.Mutex
	cond     *sync.Cond
	items    []outItem
	inflight int
	backlog  int
	limit    int // the backlog at which the reader stops reading: maxBacklog, or durBacklog (durable.go)
	closing  bool
	done     chan struct{}
}

func newOutQueue(c *conn) *outQueue {
	q := &outQueue{done: make(chan struct{}), limit: maxBacklog}
	if c.s.dur != nil {
		q.limit = durBacklog
	}
	q.cond = sync.NewCond(&q.mu)
	q.cw = &conn{s: c.s, nc: c.nc, bw: getWriter(c.nc)}
	go q.run()
	return q
}

// push queues a response built by the reader.
func (q *outQueue) push(frame, extra []byte) {
	f := append([]byte(nil), frame...)
	q.mu.Lock()
	q.items = append(q.items, outItem{frame: f, extra: extra, cost: len(f) + len(extra)})
	q.backlog += len(f) + len(extra)
	q.cond.Broadcast()
	q.mu.Unlock()
}

// begin counts a request handed to the cluster.
func (q *outQueue) begin(cost int) {
	q.mu.Lock()
	q.inflight++
	q.backlog += cost
	q.mu.Unlock()
}

// complete queues the response of a request counted by begin.
func (q *outQueue) complete(cost int, run func(cw *conn)) {
	q.mu.Lock()
	q.items = append(q.items, outItem{run: run, cost: cost, req: true})
	q.cond.Broadcast()
	q.mu.Unlock()
}

// waitRoom blocks the reader while the connection's backlog is too large.
func (q *outQueue) waitRoom() {
	q.mu.Lock()
	for q.inflight >= maxInflight || q.backlog >= q.limit {
		q.cond.Wait()
	}
	q.mu.Unlock()
}

// finish waits until every request read so far has been answered.
func (q *outQueue) finish() {
	q.mu.Lock()
	q.closing = true
	q.cond.Broadcast()
	q.mu.Unlock()
	<-q.done
}

func (q *outQueue) run() {
	defer close(q.done)
	for {
		q.mu.Lock()
		for len(q.items) == 0 && !(q.closing && q.inflight == 0) {
			q.cond.Wait()
		}
		items := q.items
		q.items = nil
		q.mu.Unlock()
		if len(items) == 0 {
			q.cw.bw.Flush()
			putWriter(q.cw.bw)
			return
		}
		for _, it := range items {
			if it.run != nil {
				it.run(q.cw)
			} else {
				q.cw.bw.Write(it.frame)
				if it.extra != nil {
					q.cw.bw.Write(it.extra)
				}
			}
		}
		q.cw.bw.Flush() // a broken connection just discards
		q.mu.Lock()
		for _, it := range items {
			q.backlog -= it.cost
			if it.req {
				q.inflight--
			}
		}
		q.cond.Broadcast()
		q.mu.Unlock()
	}
}

// clusterRead runs exec once a read is linearizable, or answers why not.
func (c *conn) clusterRead(op int, opcode uint8, rid uint64, cost int, t0 time.Time, key []byte,
	exec func(cw *conn, view replica.ReadView)) {
	leader, hint := c.s.cfg.Cluster.Leading()
	if !leader {
		c.notLeaderResp(op, opcode, rid, hint, t0)
		return
	}
	q := c.out
	q.begin(cost)
	c.s.cfg.Cluster.ReadData(key, func(o replica.Outcome) {
		q.complete(cost, func(cw *conn) {
			switch o.Kind {
			case replica.Done:
				exec(cw, o.View)
			case replica.NotLeader:
				cw.notLeaderResp(op, opcode, rid, o.Hint, t0)
			default:
				cw.errorResp(op, opcode, rid, proto.StTimeout, "no answer from a majority in time", t0)
			}
		})
	})
}

// clusterWrite proposes a write and answers with its outcome.
func (c *conn) clusterWrite(op int, opcode uint8, rid uint64, cost int, t0 time.Time, cmd []byte) {
	leader, hint := c.s.cfg.Cluster.Leading()
	if !leader {
		c.notLeaderResp(op, opcode, rid, hint, t0)
		return
	}
	q := c.out
	q.begin(cost)
	held := min(len(cmd), maxWriteBytes)
	c.s.writes.acquire(held)
	c.s.cfg.Cluster.Write(cmd, func(o replica.Outcome) {
		c.s.writes.release(held)
		q.complete(cost, func(cw *conn) {
			switch o.Kind {
			case replica.Done:
				cw.writeResult(op, opcode, rid, t0, o.Version, o.Result)
			case replica.NotLeader:
				cw.notLeaderResp(op, opcode, rid, o.Hint, t0)
			case replica.NoSpace:
				cw.errorResp(op, opcode, rid, proto.StNoSpace, "the write cannot be made durable", t0)
			case replica.SessionExpired:
				cw.errorResp(op, opcode, rid, proto.StSessionExpired, "the session result is no longer retained", t0)
			default:
				cw.errorResp(op, opcode, rid, proto.StTimeout, "no answer from a majority in time", t0)
			}
		})
	})
}

// getNow answers a GET from the state machine.
func (c *conn) getNow(op int, opcode uint8, rid uint64, key []byte, t0 time.Time, view replica.ReadView) {
	sc := c.s.cfg.Schema
	ver, val, res, _ := c.s.cfg.Engine.GetAt(key, view.At)
	if !view.Valid() {
		c.errorResp(op, opcode, rid, proto.StTimeout, "leadership changed during read", t0)
		return
	}
	if res != engine.OK {
		c.errorResp(op, opcode, rid, proto.StNotFound, "", t0)
		return
	}
	c.w.B = c.w.B[:0]
	start := sc.BeginFrame(&c.w, opcode|sc.RespBit, rid)
	c.w.U16(sc.StatusCode[proto.StOK])
	c.w.U64(ver)
	c.w.U32(uint32(len(val)))
	sc.EndFrame(&c.w, start, len(val))
	c.emit(c.w.B, val)
	c.s.cfg.Metrics.Response(op, proto.StOK, time.Since(t0))
}

// notLeaderResp answers NOT_LEADER with the leader's KVP address.
func (c *conn) notLeaderResp(op int, opcode uint8, rid uint64, hint string, t0 time.Time) {
	sc := c.s.cfg.Schema
	c.w.B = c.w.B[:0]
	start := sc.BeginFrame(&c.w, opcode|sc.RespBit, rid)
	c.w.U16(sc.StatusCode[proto.StNotLeader])
	c.w.Str("not the leader")
	c.w.Str(hint)
	sc.EndFrame(&c.w, start, 0)
	c.emit(c.w.B, nil)
	c.s.cfg.Metrics.Response(op, proto.StNotLeader, time.Since(t0))
}
