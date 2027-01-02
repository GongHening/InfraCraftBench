// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSharedPeerPort(t *testing.T) {
	// Every split allocates two fresh groups. Keep the original identities
	// distinct after the first 64 including on a snapshot stream.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	seen := make(chan string, 1)
	go ServeGroups(listener, func(group string) *Node {
		if group == "gone" {
			return nil
		}
		seen <- group
		return &Node{}
	})
	for i := 8; i < 68; i++ {
		id := fmt.Sprintf("s%d", i)
		c, err := dialPeer(listener.Addr().String(), id)
		if err != nil {
			t.Fatal(err)
		}
		if target := <-seen; target != id {
			t.Fatalf("%s reached %s", id, target)
		}
		c.Close()
	}
	if c, err := dialPeer(listener.Addr().String(), "gone"); err == nil {
		c.Close()
		t.Fatal("absent group accepted")
	}
}

func TestClockAnchorSurvivesLeadership(t *testing.T) {
	dir := t.TempDir()
	written := time.Now()
	boot := []byte("boot-a")
	uptime := int64(50 * time.Second)
	if _, err := restoreClock(dir, boot, uptime, written); err != nil {
		t.Fatal(err)
	}
	for _, skew := range []time.Duration{-180 * time.Millisecond, 180 * time.Millisecond} {
		start := written.Add(time.Second + skew)
		clock, err := restoreClock(dir, boot, uptime+int64(time.Second), start)
		if err != nil {
			t.Fatal(err)
		}
		elected := start.Add(5 * time.Second)
		base, mono := clock.termClock(elected, written.UnixNano())
		if base != written.Add(6*time.Second).UnixNano() || mono != elected {
			t.Fatal("leader inherited skewed wall time")
		}
		expiry := written.Add(10 * time.Second).UnixNano()
		if base+int64(3900*time.Millisecond) >= expiry || base+int64(4100*time.Millisecond) < expiry {
			t.Fatal("expiry moved during handoff")
		}
		if stamp, _ := clock.termClock(elected, expiry); stamp != expiry {
			t.Fatal("log clock regressed")
		}
	}
	fresh, err := restoreClock(dir, []byte("boot-b"), 0, written)
	if err != nil || fresh.unixNS != written.UnixNano() {
		t.Fatal("reused a previous boot's monotonic time")
	}
	if err := os.WriteFile(filepath.Join(dir, "clock-base"), []byte("damaged"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := restoreClock(dir, boot, uptime, written); err == nil {
		t.Fatal("accepted corrupt clock calibration")
	}
}
