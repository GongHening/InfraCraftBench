// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package server

import (
	"encoding/binary"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"kvref/internal/proto"
)

func testMetrics() *Metrics { return NewMetrics("kv_", "op", "code", 3) }

// sinkConn is the client side of a connection in these tests: it takes 16-byte frames (LSN, id) and notes the ones
// written before their LSN was durable and the ones written twice.
type sinkConn struct {
	net.Conn
	log *fakeLog

	mu          sync.Mutex
	buf         []byte
	seen        map[uint64]bool
	early, dups int
}

func newSink(log *fakeLog) *sinkConn { return &sinkConn{log: log, seen: map[uint64]bool{}} }

func sinkFrame(lsn, id uint64) []byte {
	return binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, lsn), id)
}

func (s *sinkConn) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.buf = append(s.buf, p...)
	for len(s.buf) >= 16 {
		lsn, id := binary.BigEndian.Uint64(s.buf), binary.BigEndian.Uint64(s.buf[8:])
		s.buf = s.buf[16:]
		if lsn > s.log.durableLSN() {
			s.early++
		}
		if s.seen[id] {
			s.dups++
		}
		s.seen[id] = true
	}
	return len(p), nil
}

func (s *sinkConn) has(id uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seen[id]
}

func (s *sinkConn) count() (seen, early, dups int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.seen), s.early, s.dups
}

// TestBudgetIsReturnedAtDurabilityNotByTheSocket: the write budget goes back when the write is durable, whether or
// not the client reads its responses; a client that does not read cannot keep other connections from writing.
func TestBudgetIsReturnedAtDurabilityNotByTheSocket(t *testing.T) {
	log := newFakeLog()
	srv := New(Config{Durable: log.wait, DurableLSN: log.durableLSN, LastLSN: log.lastLSN, Metrics: testMetrics()})
	go srv.dur.run()
	a, b := net.Pipe()
	defer b.Close() // nobody reads it: the writer of the connection is stuck in its first write
	q := newOutQueue(&conn{s: srv, nc: a})
	const held = 1 << 20
	for lsn := uint64(1); lsn <= 10; lsn++ {
		srv.writes.acquire(held)
		srv.dur.respond(q, sinkFrame(lsn, lsn), nil, lsn, held, proto.OpPut, proto.StOK, time.Now())
	}
	free := func() int {
		srv.writes.mu.Lock()
		defer srv.writes.mu.Unlock()
		return srv.writes.free
	}
	if got := free(); got != maxWriteBytes-10*held {
		t.Fatalf("budget %d with ten writes waiting", got)
	}
	log.advance(10)
	eventually(t, "the budget is returned", func() bool { return free() == maxWriteBytes })
	q.mu.Lock()
	inflight := q.inflight
	q.mu.Unlock()
	if inflight != 10 {
		t.Fatalf("%d responses in flight, want all 10: the client reads none", inflight)
	}
	a.Close() // the writer discards what it cannot write
	q.finish()
}

// TestRespondLooksAgainWithTheLockHeld: a write that became durable between respond's first look at the log and its
// taking the lock is not queued: if the log then stays quiet, nobody would wake up for it. Nothing runs here but
// respond, so only respond can hand the response over.
func TestRespondLooksAgainWithTheLockHeld(t *testing.T) {
	log := newFakeLog()
	log.advance(5)
	var looks atomic.Int32
	srv := New(Config{Durable: log.wait, LastLSN: log.lastLSN, Metrics: testMetrics(), DurableLSN: func() uint64 {
		if looks.Add(1) == 1 {
			return 2 // the first look: LSN 3 is not durable yet; by the second it is
		}
		return log.durableLSN()
	}})
	sink := newSink(log)
	q := newOutQueue(&conn{s: srv, nc: sink})
	srv.dur.respond(q, sinkFrame(3, 1), nil, 3, 0, proto.OpPut, proto.StOK, time.Now())
	eventually(t, "the response is written", func() bool { return sink.has(1) })
}

// TestResponseQueuedDuringAPassIsDelivered: a response that is queued after run has looked at the log but before it
// takes the lock needs more than what run saw, so run, which waits for more than that, delivers it.
func TestResponseQueuedDuringAPassIsDelivered(t *testing.T) {
	log := newFakeLog()
	sink := newSink(log)
	var srv *Server
	var q *outQueue
	var first atomic.Bool
	srv = New(Config{Durable: log.wait, LastLSN: log.lastLSN, Metrics: testMetrics(), DurableLSN: func() uint64 {
		d := log.durableLSN()
		if first.CompareAndSwap(false, true) { // run's first look: queue a response for the next LSN, then go on
			srv.dur.respond(q, sinkFrame(d+1, 1), nil, d+1, 0, proto.OpPut, proto.StOK, time.Now())
		}
		return d
	}})
	q = newOutQueue(&conn{s: srv, nc: sink})
	go srv.dur.run()
	time.Sleep(50 * time.Millisecond) // run is waiting for LSN 1 by now
	if sink.has(1) {
		t.Fatal("response written before its LSN is durable")
	}
	log.advance(1)
	eventually(t, "the response is written", func() bool { return sink.has(1) })
}

// TestDurWaitStress: readers hand over responses whose LSNs are around the durable one while the log advances in
// small steps. Every response is written exactly once and none before its LSN is durable; and when the log stops,
// every response whose LSN is durable is written without any further help (a lost wake-up would leave some).
// Run with -race.
func TestDurWaitStress(t *testing.T) {
	const readers, rounds, perRound = 8, 300, 12
	log := newFakeLog()
	srv := New(Config{Durable: log.wait, DurableLSN: log.durableLSN, LastLSN: log.lastLSN, Metrics: testMetrics()})
	go srv.dur.run()
	sinks := make([]*sinkConn, readers)
	queues := make([]*outQueue, readers)
	for i := range sinks {
		sinks[i] = newSink(log)
		queues[i] = newOutQueue(&conn{s: srv, nc: sinks[i]})
	}
	type item struct{ id, lsn uint64 }
	var items [readers][]item // [i] is appended by reader i only
	for round := 0; round < rounds; round++ {
		for i := range items {
			items[i] = items[i][:0]
		}
		stop := make(chan struct{})
		var advancer sync.WaitGroup
		advancer.Add(1)
		go func() {
			defer advancer.Done()
			rng := rand.New(rand.NewPCG(1, uint64(round)))
			for {
				select {
				case <-stop:
					return
				case <-time.After(time.Duration(rng.IntN(100)) * time.Microsecond):
					log.advance(log.durableLSN() + 1 + uint64(rng.IntN(3)))
				}
			}
		}()
		var producers sync.WaitGroup
		for i := 0; i < readers; i++ {
			producers.Add(1)
			go func() {
				defer producers.Done()
				rng := rand.New(rand.NewPCG(3, uint64(round*readers+i)))
				for j := 0; j < perRound; j++ {
					id := uint64(round*perRound + j)
					lsn := uint64(max(0, int(log.durableLSN())+rng.IntN(5)-2)) // 0: it depends on nothing
					held := 1 + rng.IntN(100)
					srv.writes.acquire(held)
					srv.dur.respond(queues[i], sinkFrame(lsn, id), nil, lsn, held, proto.OpPut, proto.StOK, time.Now())
					items[i] = append(items[i], item{id, lsn})
				}
			}()
		}
		producers.Wait()
		close(stop)
		advancer.Wait()
		durable := log.durableLSN() // the log is quiet from here to the next round
		eventually(t, "the durable responses are written", func() bool {
			for i, s := range sinks {
				for _, it := range items[i] {
					if it.lsn <= durable && !s.has(it.id) {
						return false
					}
				}
			}
			return true
		})
		log.advance(durable + 10)
	}
	for i, s := range sinks {
		eventually(t, "every response is written", func() bool { seen, _, _ := s.count(); return seen == rounds*perRound })
		if _, early, dups := s.count(); early != 0 || dups != 0 {
			t.Fatalf("reader %d: %d responses written before their LSN was durable, %d twice", i, early, dups)
		}
	}
	eventually(t, "the budget is returned", func() bool {
		srv.writes.mu.Lock()
		defer srv.writes.mu.Unlock()
		return srv.writes.free == maxWriteBytes
	})
	for _, q := range queues {
		q.finish()
	}
}
