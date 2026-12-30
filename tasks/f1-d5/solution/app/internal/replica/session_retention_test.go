// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"testing"
	"time"

	"kvref/internal/engine"
	"kvref/internal/raft"
)

func TestSessionReplayAfterActivityOnAnotherShard(t *testing.T) {
	const capacity = 1 << 20
	const client = 17
	shard := func() *fsm {
		return newFSM(engine.New(capacity), []string{"n1"}, capacity)
	}
	apply := func(f *fsm, sec int64, data []byte, result engine.Result, version uint64) {
		t.Helper()
		stamp(data, sec*int64(time.Second))
		got, reply := f.apply(&raft.Entry{
			Type: raft.EntryNormal, Term: 1, Index: f.applied + 1, Data: data,
		})
		if !reply || got.Kind != Done || got.Result != result || got.Version != version {
			t.Fatalf("at %d s: reply=%t outcome=%+v, want result %d version %d", sec, reply, got, result, version)
		}
	}
	first := func() []byte {
		return EncodePut([]byte("a"), []byte("first"), false, 0, 0, true, client, 1)
	}
	conditional := func() []byte {
		return EncodePut([]byte("a"), []byte("conditional"), true, 2, 0, true, client, 2)
	}
	a, b := shard(), shard()
	apply(a, 10, first(), engine.OK, 1)
	apply(a, 11, conditional(), engine.VersionMismatch, 0)

	// Preserve the nonzero sweep timestamp that an older snapshot could carry.
	a.sess.swept = int64(10 * time.Second)
	meta := snapMeta{Index: a.applied, Term: a.appliedTerm, Clock: a.clock.Load(), Voters: a.voters, QuotaLimit: capacity}
	cur := a.eng.BeginSnapshot()
	path, _, err := writeSnapshot(t.TempDir(), meta, a.sess.clone(), cur, renameSnapshot)
	cur.Close()
	if err != nil {
		t.Fatal(err)
	}
	restored := shard()
	_, err = readSnapshot(path, func(m snapMeta, ss *sessions) {
		restored.applied, restored.appliedTerm = m.Index, m.Term
		restored.clock.Store(m.Clock)
		restored.sess = ss
	}, func(m *engine.Mutation) { restored.eng.Load(m, 0) })
	if err != nil {
		t.Fatal(err)
	}
	if restored.sess.swept != a.sess.swept {
		t.Fatal("snapshot lost the legacy sweep timestamp")
	}

	// The client is active on B while A sees no writes for over 610 s.
	apply(b, 600, EncodePut([]byte("z"), []byte("other"), false, 0, 0, true, client, 3), engine.OK, 1)
	apply(restored, 630, EncodePut([]byte("a"), []byte("new"), false, 0, 0, false, 0, 0), engine.OK, 2)
	// A fresh evaluation of the condition would now succeed.
	apply(restored, 631, conditional(), engine.VersionMismatch, 0)
	apply(restored, 632, first(), engine.OK, 1)
	if ver, value, result, _ := restored.eng.Get([]byte("a")); result != engine.OK || ver != 2 || string(value) != "new" {
		t.Fatalf("retries changed value: result=%d version=%d value=%q", result, ver, value)
	}
	if s := restored.sess.m[client]; s == nil || s.last != meta.Clock || s.highest != 2 {
		t.Fatal("cached replies changed the latest local session write")
	}
}

func TestSessionResultWindowStaysBounded(t *testing.T) {
	var s session
	const count = 4096
	for seq := uint64(1); seq <= count; seq++ {
		s.record(seq, seq, engine.OK, int64(seq))
		if len(s.results) > sessionResults+sessionResults/4 {
			t.Fatalf("retained %d results at seq %d", len(s.results), seq)
		}
	}
	for seq := uint64(count - 1024 + 1); seq <= count; seq++ {
		if r, ok := s.lookup(seq); !ok || r.version != seq || r.res != engine.OK {
			t.Fatalf("missing or incorrect retained result for seq %d", seq)
		}
	}
}
