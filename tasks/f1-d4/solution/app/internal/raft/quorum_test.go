// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package raft

import (
	"slices"
	"testing"
)

func TestLateAckCannotAdvanceRemovedMember(t *testing.T) {
	r := newSim(t, 3, 4, 3).nodes["n1"].r
	r.becomeCandidate()
	r.becomeLeader()
	ack := func(id string, index uint64) {
		r.Step(Message{Type: MsgAppResp, From: id, Index: index, Hint: index, Term: r.term})
	}
	r.StableTo(1, r.term)
	ack("n2", 1)
	ack("n3", 1)
	index, err := r.ProposeConfig([]string{"n1", "n2"})
	if err != nil {
		t.Fatal(err)
	}
	r.StableTo(index, r.term)
	ack("n2", index)
	ack("n3", index) // the final reply arrives after retirement
	r.Ready()
	r.bcastHeartbeat()
	for _, m := range r.Ready().Messages {
		if m.To == "n3" {
			if m.Type != MsgHeartbeat || m.Commit > 1 {
				t.Fatalf("late reply advanced a spare: %+v", m)
			}
			return
		}
	}
	t.Fatal("spare did not receive a heartbeat")
}

// A single durable reply may cover both the configuration and later writes.
// Its contribution must be counted again against the new set of voters.
func TestQuorumChangesAtConfiguration(t *testing.T) {
	for _, inherited := range []bool{false, true} {
		t.Run(map[bool]string{false: "current", true: "inherited"}[inherited], func(t *testing.T) {
			peers := []string{"n1", "n2", "n3", "n4"}
			r := newSim(t, 3, 4, 3).nodes["n1"].r
			elect := func() {
				r.becomeCandidate()
				r.becomeLeader()
			}
			ack := func(id string, index uint64) {
				r.Step(Message{Type: MsgAppResp, From: id, Index: index, Hint: index, Term: r.term})
			}
			elect()
			r.StableTo(1, r.term)
			ack("n2", 1)
			conf, err := r.ProposeConfig(peers)
			if err != nil {
				t.Fatal(err)
			}
			put, err := r.Propose([]Entry{{Type: EntryNormal, Data: []byte("write")}})
			if err != nil {
				t.Fatal(err)
			}
			r.StableTo(put, r.term)
			if inherited {
				r.becomeFollower(r.term, None)
				elect() // the new term's no-op follows an uncommitted old configuration
				r.StableTo(r.LastIndex(), r.term)
				ack("n2", put)
				if r.Committed() >= conf {
					t.Fatal("committed a previous-term entry without a current-term quorum")
				}
			}
			ack("n2", r.LastIndex())
			if r.Committed() != conf || !slices.Equal(r.Voters(), peers) {
				t.Fatalf("two replicas committed through %d, want only configuration %d", r.Committed(), conf)
			}
			ack("n3", r.LastIndex())
			if r.Committed() != r.LastIndex() {
				t.Fatalf("three durable replicas did not commit the suffix: %d", r.Committed())
			}
		})
	}
}
