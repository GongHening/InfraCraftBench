// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package service

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// threeControllers returns controllers that reach each other and do nothing on their own, and
// functions that cut them off.
func threeControllers(t *testing.T) (group [3]*controller, cut [3]func()) {
	config := fiveNodes().Config
	for i, id := range []string{"c1", "c2", "c3"} {
		c := &controller{Server: &Server{client: http.DefaultClient}, rank: i}
		mux := http.NewServeMux()
		c.handle(mux)
		web := httptest.NewServer(mux)
		t.Cleanup(web.Close)
		config.Nodes = append(config.Nodes, Node{ID: id, Role: "control", URL: web.URL})
		group[i], cut[i] = c, web.Close
	}
	for i, c := range group {
		c.Config = config
		for j, n := range c.members("control") {
			if i != j {
				c.peers = append(c.peers, n)
			}
		}
	}
	return group, cut
}

func TestNewLeaderKnowsTheLatestStateAfterALossOfMemory(t *testing.T) {
	for _, reachable := range []bool{false, true} {
		group, cut := threeControllers(t)
		old := group[0].campaign(context.Background())
		if old == nil {
			t.Fatal("no leader although nobody has a state yet")
		}
		// The first two have shown a state that the third one has missed. Then the first one restarts.
		latest := old.successor()
		group[1].accept(latest)
		group[2].accept(old)
		group[0].promised, group[0].known = 0, 0
		for _, c := range group {
			c.heard = time.Time{}
		}
		if !reachable {
			cut[1]()
		}
		next := group[2].campaign(context.Background())
		if !reachable && next != nil {
			t.Error("elected without the only controller that still has the latest state")
		}
		if reachable && (next == nil || !next.newer(latest.sighting)) {
			t.Error("the new leader does not go on from the latest state")
		}
	}
}
