// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"kvref/internal/engine"
	"kvref/internal/raft"
)

func sessionPut(t *testing.T, n *Node, seq uint64, cond bool) Outcome {
	t.Helper()
	ch := make(chan Outcome, 1)
	n.Write(EncodePut([]byte("key"), []byte("original"), cond, 0, 0, true, 41, seq),
		func(o Outcome) { ch <- o })
	return answer(t, "session write", ch, 3*time.Second)
}

func TestSessionReplayOnFullVolume(t *testing.T) {
	n := startLeader(t, &logVolume{segments: 0})
	want := []Outcome{sessionPut(t, n, 1, false), sessionPut(t, n, 2, true)}
	if want[0].Kind != Done || want[0].Version != 1 || want[1].Kind != Done || want[1].Result != engine.VersionMismatch {
		t.Fatal(want)
	}
	for i := 0; i < 40; i++ {
		if o := answer(t, "fill", write(n, "fill", mib), 3*time.Second); o.Kind == NoSpace {
			break
		}
	}
	if o := sessionPut(t, n, 3, false); o.Kind != NoSpace {
		t.Fatalf("new write did not reach admission refusal: %+v", o)
	}
	for i, expected := range want {
		if o := sessionPut(t, n, uint64(i+1), i == 1); o != expected {
			t.Errorf("retry %d: got %+v, want %+v", i+1, o, expected)
		}
	}
	if ver, val, res, _ := n.eng.Get([]byte("key")); ver != 1 || string(val) != "original" || res != engine.OK {
		t.Fatalf("replay changed the stored value: %d %q %d", ver, val, res)
	}
}

func TestRemovedMemberDropsStateAndRejoins(t *testing.T) {
	nodes := startCluster(t, &logVolume{segments: -1}, 3)
	l, f := nodes[0], nodes[1]
	if o := sessionPut(t, l, 1, false); o.Kind != Done || o.Version != 1 {
		t.Fatal(o)
	}
	wait := func(what string, ok func() bool) {
		t.Helper()
		for end := time.Now().Add(5 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("%s: status %+v applied %d leader %d", what, f.Status(), f.Applied(), l.Applied())
			}
		}
	}
	change := func(add bool) {
		t.Helper()
		rec := httptest.NewRecorder()
		l.changeMembers(rec, "/admin/v1", f.self, add)
		if rec.Code != http.StatusOK {
			t.Fatalf("membership change: %d %s", rec.Code, rec.Body)
		}
	}
	wait("initial replication", func() bool { return f.Applied() >= l.Applied() })
	if live, used, _ := f.eng.Stats(); live != 1 || used == 0 {
		t.Fatal("member did not hold initial key")
	}
	change(false)
	wait("retirement", func() bool {
		live, used, _ := f.eng.Stats()
		return f.Status().Role == raft.RoleSpare && live == 0 && used == 0
	})
	if o := answer(t, "write while removed", write(l, "later", []byte("value")), 3*time.Second); o.Kind != Done {
		t.Fatal(o)
	}
	change(true)
	wait("readmission", func() bool {
		return f.Status().Role == raft.RoleFollower && f.Applied() >= l.Applied()
	})
	for k, v := range map[string]string{"key": "original", "later": "value"} {
		if ver, val, res, _ := f.eng.Get([]byte(k)); ver != 1 || string(val) != v || res != engine.OK {
			t.Fatalf("after readmission %q: %d %q %d", k, ver, val, res)
		}
	}
}

// n4 joined at 11, then left at 12 before it caught up. Its snapshot
// transfer can finish after the heartbeat notifying it of the removal.
func TestLateSnapshotCannotRepopulateSpare(t *testing.T) {
	for _, included := range []bool{false, true} {
		dir := t.TempDir()
		current := []string{"n1", "n2", "n3"}
		voters := current
		if included {
			voters = append(voters, "n4")
		}
		n, err := Open(Config{Self: "n4", DataDir: dir, Members: current, Log: nopLog{},
			Nodes:  []NodeInfo{{Name: "n1"}, {Name: "n2"}, {Name: "n3"}, {Name: "n4"}},
			Engine: engine.New(1 << 20), Hooks: Hooks{Fatal: func(msg string, err error) { t.Fatalf("%s: %v", msg, err) }}})
		if err != nil {
			t.Fatal(err)
		}
		defer n.hs.Close()
		defer n.wal.Close()
		n.r.Step(raft.Message{Type: raft.MsgHeartbeat, From: "n1", Term: 2, Reject: true, Index: 12,
			Entries: []raft.Entry{{Type: raft.EntryConfig, Index: 12, Data: raft.EncodeConfig(current)}}})
		n.ready()
		sender := engine.New(1 << 20)
		sender.Load(&engine.Mutation{Kind: engine.MutPut, Key: "k", Value: []byte("v"), Version: 1}, 0)
		cur := sender.BeginSnapshot()
		index := uint64(10)
		if included {
			index++
		}
		meta := snapMeta{Index: index, Term: 1, Clock: 123, Voters: voters}
		_, _, err = writeSnapshot(dir, meta, newSessions(), cur, renameSnapshot)
		cur.Close()
		if err != nil {
			t.Fatal(err)
		}
		if n.r.InstallSnapshot(raft.SnapMeta{Index: index, Term: 1, Voters: voters}) {
			n.applyHanded = index
			n.snapHanded.Store(index)
			n.ready()
		}
		close(n.stopc)
		n.applyLoop()
		live, used, _ := n.eng.Stats()
		if n.Status().Role != raft.RoleSpare || live != 0 || used != 0 {
			t.Errorf("snapshot %d revived a removed replica: role %v, live %d, used %d", index, n.Status().Role, live, used)
		}
	}
}
