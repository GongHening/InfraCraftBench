// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"fmt"
	"testing"
)

func TestLongReleaseClaimsAndSimultaneousLoans(t *testing.T) {
	pool := NewPool([]EngineRef{{Node: "x"}, {Node: "y"}, {Node: "z"}, {Node: "w"}})
	if engine, _ := pool.claim(nil, "ax0-r8", true, 900); engine != nil {
		t.Fatal("an engine took a request before its first probe")
	}
	for _, e := range pool.engines {
		e.setHealthy(true)
	}
	var finish []func()
	for i := 0; i < 32; i++ {
		release := fmt.Sprintf("ax%d-r8", i)
		owner, closeFirst := pool.claim(nil, release, true, 900)
		peer, closePeer := pool.claim(nil, release, true, 900)
		if owner == nil || peer != owner {
			t.Fatal("lost release affinity during concurrent admission")
		}
		closePeer()
		finish = append(finish, closeFirst)
	}
	for i := 0; i < 4; i++ {
		_, closeShort := pool.claim(nil, fmt.Sprintf("new%d-r2", i), true, 6)
		finish = append(finish, closeShort)
	}
	for _, e := range pool.engines {
		if len(e.long) != 8 || e.loans != 1 {
			t.Fatalf("node %s has %d long releases and %d loans", e.Node, len(e.long), e.loans)
		}
	}
	for _, done := range finish {
		done()
	}
	for _, e := range pool.engines {
		if len(e.long) != 0 || e.loans != 0 || e.active.Load() != 0 {
			t.Fatal("leaked placement claim")
		}
	}
}
