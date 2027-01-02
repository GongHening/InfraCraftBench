// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package raft

import "testing"

func TestCommitAcrossMemberAddition(t *testing.T) {
	peers := []string{"a", "b", "c", "d"}
	for _, n := range []int{2, 3} {
		r := New(Options{ID: "a", Peers: peers, ElectionTicks: 10, HeartbeatTicks: 2, MaxMsgBytes: 65536, MaxInflight: 8, CacheBytes: 65536, FetchBytes: 65536, Seed: 1}, Restored{First: 1, Voters: peers[:n]})
		r.becomeCandidate()
		r.becomeLeader()
		match := func(id string) {
			r.Step(Message{From: id, Type: MsgAppResp, Term: r.term, Index: r.LastIndex(), Hint: r.LastIndex()})
		}
		r.StableTo(r.LastIndex(), r.term)
		match("b")
		boundary, err := r.ProposeConfig(peers[:n+1])
		if err != nil {
			t.Fatal(err)
		}
		if _, err = r.Propose([]Entry{{Type: EntryNormal, Data: []byte("x")}}); err != nil {
			t.Fatal(err)
		}
		r.StableTo(r.LastIndex(), r.term)
		match("b")
		if n == 3 {
			if r.Committed() != boundary {
				t.Fatalf("two of four voters committed suffix at %d after membership at %d", r.Committed(), boundary)
			}
			match("c")
		}
		if r.Committed() != r.LastIndex() {
			t.Fatal("new quorum could not commit")
		}
	}
}
