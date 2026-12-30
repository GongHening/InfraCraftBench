// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package server

import (
	"bytes"
	"fmt"
	"testing"

	"kvref/internal/engine"
	"kvref/internal/proto"
)

// startVolatile runs a server the way main does for a task without a log: the engine owns small values, so the
// connections use their buffers for one request after the other.
func startVolatile(t *testing.T) *testServer {
	t.Helper()
	eng := engine.New(1 << 30)
	eng.OwnValues()
	return startServer(t, func(cfg *Config) {
		cfg.Engine = eng
		cfg.Durable, cfg.DurableLSN, cfg.LastLSN = nil, nil, nil
	})
}

// TestReusedBuffers: pipelined requests of all sizes do not see each other's bytes, neither in the store nor in the
// responses.
func TestReusedBuffers(t *testing.T) {
	ts := startVolatile(t)
	c := ts.dial()
	const n = 100
	key := func(i int) string { return fmt.Sprintf("%0*d", 3+i%40, i) }
	value := func(i, round int) []byte {
		size := (i * 997) % 4000
		if i%10 == 9 {
			size = engine.MaxOwned - 100 + 50*(i%7) // around the size that the engine still copies
		}
		return bytes.Repeat([]byte{byte('a' + (i+round)%26)}, size)
	}
	for round := 0; round < 3; round++ {
		var frames []byte
		var puts, gets []uint64
		for i := 0; i < n; i++ {
			rid, f := c.putFrame(key(i), value(i, round), false, 0)
			puts = append(puts, rid)
			frames = append(frames, f...)
		}
		for i := 0; i < n; i++ {
			rid, f := c.getFrame(key(i))
			gets = append(gets, rid)
			frames = append(frames, f...)
		}
		c.send(frames)
		rs := c.expect(append(puts, gets...)...)
		for i := 0; i < n; i++ {
			version := uint64(round + 1)
			mustBe(t, rs[puts[i]], proto.StOK, version)
			mustBe(t, rs[gets[i]], proto.StOK, version)
			want := value(i, round)
			if r := rs[gets[i]]; r.valueLen != len(want) || (len(want) <= 4096 && !bytes.Equal(r.value, want)) {
				t.Fatalf("round %d: GET %s returned another value (%d bytes, want %d)", round, key(i), r.valueLen, len(want))
			}
		}
	}
}

// TestPagesAreNotHeld: a connection does not keep the memory of a SCAN page once it has sent it.
func TestPagesAreNotHeld(t *testing.T) {
	ts := startVolatile(t)
	c := ts.dial()
	const n, size = 10, 100 << 10
	for i := 0; i < n; i++ {
		rid := c.put(fmt.Sprintf("k%d", i), string(make([]byte, size)))
		mustBe(t, c.expect(rid)[rid], proto.StOK, 1)
	}
	rid := c.scan("k", "l")
	if r := c.expect(rid)[rid]; r.status != proto.StOK || r.entries != n {
		t.Fatalf("SCAN: %v", r)
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	for conn := range ts.conns {
		if held := cap(conn.w.B) + cap(conn.req); held > 2*engine.MaxOwned {
			t.Fatalf("an idle connection holds %d bytes of a request or a response", held)
		}
	}
}
