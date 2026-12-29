// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package server

import (
	"container/heap"
	"sync"
	"time"

	"kvref/internal/engine"
)

// Crash-recovery tasks (F1-D3): a response that shows state the log has not made durable yet has to wait, or a
// crash could undo something a client has seen. That is the last change of the key a response observed (its LSN), or,
// for a response that shows the store as a whole (STATS, NO_SPACE for the capacity), every write the log has been
// handed (lastLSN). The reader of a connection does not wait for it. It goes on reading and executing, and hands every
// response to the connection's writer goroutine (cluster.go) as soon as everything the response depends on is durable.
// Responses may leave a connection in any order (kvp.md 3.3), so a request that depends on nothing, or on an older
// write, is not held up by a write that waits for its fsync. A response is counted in the metrics when it leaves.
//
// durWait is the one place that waits for the log. Its goroutine never touches a connection, so a slow client
// delays nobody else.

// durItem is a response that waits for the LSN it depends on.
type durItem struct {
	lsn, seq uint64 // seq orders the responses that wait for the same LSN
	q        *outQueue
	cost     int
	run      func(cw *conn)
	held     int // write budget to give back when the write is durable
}

// durHeap holds the waiting responses, the lowest LSN first.
type durHeap []durItem

func (h durHeap) Len() int { return len(h) }
func (h durHeap) Less(i, j int) bool {
	return h[i].lsn < h[j].lsn || h[i].lsn == h[j].lsn && h[i].seq < h[j].seq
}
func (h durHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *durHeap) Push(x any)   { *h = append(*h, x.(durItem)) }
func (h *durHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	old[n-1] = durItem{} // do not keep the connection and its response alive
	*h = old[:n-1]
	return x
}

type durWait struct {
	durable func() uint64    // the highest durable LSN, without blocking
	wait    func(lsn uint64) // blocks until lsn is durable
	writes  *writeBudget

	mu  sync.Mutex
	h   durHeap
	seq uint64
}

// respond queues a response for q's writer once lsn is durable (0: it depends on nothing), and gives back
// the write budget it holds (held bytes) at that moment. The writer counts it in the metrics, as a response to an
// operation op with status st to a request that was received at t0, as it writes it. The caller is the connection's
// reader.
func (d *durWait) respond(q *outQueue, frame, extra []byte, lsn uint64, held int, op, st int, t0 time.Time) {
	f := append([]byte(nil), frame...) // the reader reuses its buffer
	cost := len(f) + len(extra)
	run := func(cw *conn) {
		// Counted before it is written: a client that has the response always finds it counted.
		cw.s.cfg.Metrics.Response(op, st, time.Since(t0))
		cw.bw.Write(f)
		if extra != nil {
			cw.bw.Write(extra)
		}
	}
	q.begin(cost) // a request in flight until the writer has written it
	if lsn > d.durable() {
		d.mu.Lock()
		// Look again with the lock held. run reads the durable LSN before it takes the lock and then waits for
		// more than that, so a response queued after its pass has an LSN above what it read and is seen by the
		// next pass. One that became durable meanwhile must not be queued: nobody would wake up for it.
		if lsn > d.durable() {
			d.seq++
			heap.Push(&d.h, durItem{lsn: lsn, seq: d.seq, q: q, cost: cost, run: run, held: held})
			d.mu.Unlock()
			return
		}
		d.mu.Unlock()
	}
	if held > 0 {
		d.writes.release(held)
	}
	q.complete(cost, run)
}

// run hands over the responses whose LSN has become durable, each time the log has made more durable.
func (d *durWait) run() {
	var ready []durItem
	for {
		lsn := d.durable()
		d.mu.Lock()
		for len(d.h) > 0 && d.h[0].lsn <= lsn {
			ready = append(ready, heap.Pop(&d.h).(durItem))
		}
		d.mu.Unlock()
		held := 0
		for i := range ready {
			held += ready[i].held
		}
		if held > 0 {
			d.writes.release(held)
		}
		for i := range ready {
			ready[i].q.complete(ready[i].cost, ready[i].run)
		}
		clear(ready)
		ready = ready[:0]
		d.wait(lsn + 1) // whatever is queued from now on needs more (see respond)
	}
}

// durBacklog is the unwritten response bytes at which the reader of a connection of a crash-recovery task stops
// reading; REQ-F1-RES-003 allows 16 MiB. The server keeps a private copy of every response that waits for the log
// (a replicated task builds its responses when they are written, and holds none), and REQ-F1-RES-002 gives a
// connection 16 MiB in all, buffers and slack included: a client that pipelines SCANs of large pages and does not read
// held about 20 MiB on the server at maxBacklog, and holds about 11 MiB at this bound, as it did when the reader
// still waited for the log.
const durBacklog = maxBacklog / 2

// reserveWrite takes the budget for a PUT or DELETE of n request bytes (crash-recovery tasks), as clusterWrite
// does: the reader no longer waits for the log, so the writes it has executed but not yet made durable are
// bounded here (REQ-F1-RES-002). The response gives the budget back when the write is durable.
func (c *conn) reserveWrite(n int) int {
	if c.s.dur == nil {
		return 0
	}
	held := min(n+128, maxWriteBytes) // 128 covers what the log reserves for a record besides key and value
	c.s.writes.acquire(held)
	return held
}

// setWritten sets what the response to a write depends on: its LSN, and the budget it holds until then. A write
// that was not applied gives the budget back at once.
func (c *conn) setWritten(lsn uint64, held int, res engine.Result) {
	if res != engine.OK && held > 0 {
		c.s.writes.release(held)
		held = 0
	}
	if res == engine.NoSpace {
		// The engine returns no LSN for it: it refused the write on the used bytes of the whole store (or the log
		// refused it), and those count writes that are not durable yet. See lastLSN.
		lsn = c.lastLSN()
	}
	c.lsn, c.held = lsn, held
}

// lastLSN is what a response that shows the state of the whole store depends on (STATS, NO_SPACE): the last LSN the
// log has handed out. That is at least the LSN of every write whose effect the answer shows, because a write gets
// its LSN before the engine applies it, provided it is read after the engine has answered, as the callers do. A
// crash could undo those writes, so the response leaves when the log has made them all durable, at most one group
// commit later. It is 0, and nothing waits, for tasks without a log.
func (c *conn) lastLSN() uint64 {
	if c.s.dur == nil {
		return 0
	}
	return c.s.cfg.LastLSN()
}
