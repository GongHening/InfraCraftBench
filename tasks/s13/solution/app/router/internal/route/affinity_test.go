// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package route

import (
	"encoding/hex"
	"testing"
	"time"
)

func texts(hashes ...Hash) []string {
	var out []string
	for _, h := range hashes {
		out = append(out, hex.EncodeToString(h[:]))
	}
	return out
}

func TestChainHashesFullBlocksOnly(t *testing.T) {
	tokens := make([]uint32, 47)
	for i := range tokens {
		tokens[i] = uint32(100 + i)
	}
	hashes := ChainHashes(tokens, 512, v1, "acme")
	if len(hashes) != 2 {
		t.Fatalf("got %d hashes, want 2", len(hashes))
	}
	again := ChainHashes(tokens[:32], 512, v1, "acme")
	if again[0] != hashes[0] || again[1] != hashes[1] {
		t.Fatal("chain must depend only on the prefix")
	}
	if other := ChainHashes(tokens, 512, v1, "globex"); other[0] == hashes[0] {
		t.Fatal("two domains share a hash")
	}
	if capped := ChainHashes(tokens, 1); len(capped) != 1 {
		t.Fatal("maxBlocks ignored")
	}
}

func TestDigestFollowsChanges(t *testing.T) {
	index := NewDigestIndex()
	hashes := ChainHashes(make([]uint32, 64), 512)
	for _, step := range []struct {
		reply digestReply
		match int
	}{
		{digestReply{Incarnation: "a", Cursor: 3, Reset: true, Stored: texts(hashes[0], hashes[1], hashes[2])}, 3},
		{digestReply{Incarnation: "a", Cursor: 4, Removed: texts(hashes[1])}, 1},
		{digestReply{Incarnation: "a", Cursor: 6, Stored: texts(hashes[1], hashes[3])}, 4},
		{digestReply{Incarnation: "b", Cursor: 1, Reset: true, Stored: texts(hashes[0])}, 1},
	} {
		if err := index.apply("r1", &step.reply); err != nil {
			t.Fatal(err)
		}
		if match := index.Match("r1", hashes); match != step.match {
			t.Fatalf("matched %d blocks after %+v, want %d", match, step.reply, step.match)
		}
	}
	if err := index.apply("r1", &digestReply{Reset: true, Stored: []string{"0011223344556677"}}); err == nil {
		t.Fatal("accepted a short hash")
	}
}

func TestChoosePrefersLongestPrefix(t *testing.T) {
	pool := openPool(t, t.TempDir())
	index := NewDigestIndex()
	hashes := ChainHashes(make([]uint32, 64), 512)
	index.apply("r2", &digestReply{Reset: true, Stored: texts(hashes[0], hashes[1])})
	index.apply("r3", &digestReply{Reset: true, Stored: texts(hashes[0])})
	tried := map[*Replica]bool{}
	for _, want := range []string{"r2", "r3", "r1"} {
		r := pool.Choose(v1, hashes, index, tried)
		if r == nil || r.Name != want {
			t.Fatalf("chose %v, want %s", r, want)
		}
		tried[r] = true
	}
	if r := pool.Choose(v1, hashes, index, tried); r != nil {
		t.Fatalf("chose %s again", r.Name)
	}
}

func TestNewPromptKeepsItsReplica(t *testing.T) {
	pool := openPool(t, t.TempDir())
	index := NewDigestIndex()
	hashes := ChainHashes(make([]uint32, 16), 512)
	first := pool.Choose(v1, hashes, index, nil)
	for _, r := range pool.Replicas() {
		if r != first {
			place(t, pool, r.Name, v1, Draining)
			break
		}
	}
	if again := pool.Choose(v1, hashes, index, nil); again != first {
		t.Fatalf("moved from %s to %s because another replica left", first.Name, again.Name)
	}
}

func TestAvoidedReplicaServesWhenNoOtherCan(t *testing.T) {
	pool := openPool(t, t.TempDir())
	place(t, pool, "r1", v1, Draining)
	pool.named("r2").Avoid(10 * time.Second)
	pool.named("r3").Avoid(20 * time.Second)
	if r := pool.Choose(v1, nil, NewDigestIndex(), nil); r == nil || r.Name != "r2" {
		t.Fatalf("chose %v, want the replica that is avoided for the shorter time", r)
	}
}
