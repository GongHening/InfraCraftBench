// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"testing"
	"time"

	"kvref/internal/engine"
	"kvref/internal/raft"
)

func TestReadTimeSurvivesApplyWait(t *testing.T) {
	const readAt = int64(11 * time.Second)
	e := engine.New(1 << 20)
	f := newFSM(e, nil, 1<<20)
	f.clock.Store(int64(10 * time.Second))
	if _, status, _ := e.Put([]byte("a"), []byte("old"), false, 0, 250); status != engine.OK {
		t.Fatal(status)
	}
	if _, status, _ := e.Put([]byte("b"), []byte("live"), false, 0, 0); status != engine.OK {
		t.Fatal(status)
	}
	for _, applied := range []uint64{0, 1} {
		n := &Node{}
		n.applied.Store(applied)
		var got Outcome
		replies := 0
		n.waitApplied(1, &readReq{throughTail: true, readAt: readAt, done: func(o Outcome) {
			got = o
			replies++
		}})
		if applied == 0 {
			if replies != 0 {
				t.Fatal("read completed before its index was applied")
			}
			n.applied.Store(1)
			n.releaseReads(1)
		}
		if replies != 1 || got.Kind != Done || got.ReadAt != readAt {
			t.Fatalf("applied=%d replies=%d outcome=%+v", applied, replies, got)
		}
		if _, _, status, _ := e.GetAt([]byte("a"), got.ReadAt); status != engine.NotFound {
			t.Fatal("GET exposed an expired value")
		}
		rows, more, _ := e.ScanAt("", "", 1, 4096, 16, got.ReadAt)
		if more || len(rows) != 1 || rows[0].Key != "b" {
			t.Fatalf("SCAN counted an expired value: %v more=%v", rows, more)
		}
	}
	// The read must leave expiration and version changes to the apply loop.
	if _, _, status, _ := e.Get([]byte("a")); status != engine.OK {
		t.Fatal("a read changed the applied state")
	}
	data := EncodePut([]byte("a"), []byte("new"), true, 0, 0, false, 0, 0)
	stamp(data, readAt)
	o, reply := f.apply(&raft.Entry{Index: 1, Term: 1, Type: raft.EntryNormal, Data: data})
	if !reply || o.Kind != Done || o.Result != engine.OK || o.Version != 2 {
		t.Fatalf("conditional write lost the expired version: %+v", o)
	}
}

func TestRetiredShardReleasesSynchronousRequests(t *testing.T) {
	for _, op := range []string{"read", "through-tail", "write"} {
		t.Run(op, func(t *testing.T) {
			n := &Node{eng: engine.New(1 << 20), stopc: make(chan struct{}), readc: make(chan *readReq, 1), propc: make(chan *proposal, 1)}
			reply := make(chan Outcome, 1)
			go func() {
				if op == "write" {
					reply <- n.WriteSync(EncodeDelete([]byte("a"), false, 0, false, 0, 0))
					return
				}
				reply <- n.ReadSync(op == "through-tail")
			}()
			var complete func(Outcome)
			select {
			case rq := <-n.readc:
				complete = rq.done
			case p := <-n.propc:
				complete = p.done
			case <-time.After(time.Second):
				t.Fatal("request did not reach queue")
			}
			close(n.stopc)
			select {
			case o := <-reply:
				if o.Kind != Timeout {
					t.Fatalf("unexpected result after retirement: %+v", o)
				}
			case <-time.After(time.Second):
				t.Fatal("stopped shard did not release caller")
			}
			late := make(chan struct{})
			go func() {
				complete(Outcome{Kind: Done})
				close(late)
			}()
			select {
			case <-late:
			case <-time.After(time.Second):
				t.Fatal("late completion blocked the apply loop")
			}
		})
	}
}
