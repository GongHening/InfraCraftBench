// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"kvref/internal/raft"
)

// statusServer serves the cluster status of name, listing stale as the
// members for the first staleFor requests and fresh afterwards.
func statusServer(t *testing.T, name string, stale, fresh []string, staleFor int64) (string, *atomic.Int64) {
	hits := new(atomic.Int64)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/admin/v1/cluster" {
			http.NotFound(w, r)
			return
		}
		members := fresh
		if hits.Add(1) <= staleFor {
			members = stale
		}
		l := name
		writeJSON(w, http.StatusOK, ClusterStatus{Node: name, Role: "leader", Leader: &l, Members: members, Term: 2})
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://"), hits
}

// removedLeader is n1 just after it committed its own removal: n2 has taken
// over, n3 is unreachable.
func removedLeader(n2Admin string) *Node {
	n := &Node{self: "n1", info: map[string]NodeInfo{
		"n1": {Name: "n1", Admin: "127.0.0.1:1"},
		"n2": {Name: "n2", Admin: n2Admin},
		"n3": {Name: "n3", Admin: "127.0.0.1:1"},
	}}
	n.status.Store(&Status{Node: "n1", Role: raft.RoleFollower, Leader: "n2", Term: 2, Members: []string{"n2", "n3"}})
	return n
}

// TestRemoteStatusWaitsForTheChange: a leader that removed itself answers
// with a remaining member's view only once that view no longer lists it. The
// new leader lists it until its own first entry commits.
func TestRemoteStatusWaitsForTheChange(t *testing.T) {
	addr, hits := statusServer(t, "n2", []string{"n1", "n2", "n3"}, []string{"n2", "n3"}, 3)
	cs, ok := removedLeader(addr).remoteStatus("/admin/v1")
	if !ok || cs.Node != "n2" || slices.Contains(cs.Members, "n1") {
		t.Fatalf("remoteStatus = %+v, %v", cs, ok)
	}
	if h := hits.Load(); h != 4 {
		t.Fatalf("%d requests to the new leader, want 4", h)
	}
}

// TestRemoteStatusGivesUp: when no remaining member drops this node within
// the wait, there is no remote view, and the caller answers with its own
// (which no longer lists it either).
func TestRemoteStatusGivesUp(t *testing.T) {
	defer func(d time.Duration) { remoteStatusWait = d }(remoteStatusWait)
	remoteStatusWait = 200 * time.Millisecond
	addr, hits := statusServer(t, "n2", []string{"n1", "n2", "n3"}, nil, 1<<62)
	start := time.Now()
	if cs, ok := removedLeader(addr).remoteStatus("/admin/v1"); ok {
		t.Fatalf("remoteStatus = %+v, want none", cs)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("remoteStatus took %v with a wait of 200 ms", d)
	}
	if hits.Load() < 2 {
		t.Fatalf("asked the new leader %d times, want it asked again", hits.Load())
	}
}
