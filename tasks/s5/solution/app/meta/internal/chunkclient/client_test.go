// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package chunkclient

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"tidewater/meta/internal/config"
)

func TestDeleteReplicaAcceptsReplacedCopy(t *testing.T) {
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		code := "STALE_EPOCH"
		if r.Header.Get("x-tide-meta-epoch") == "2" {
			code = "STALE_REPLICA"
		}
		w.WriteHeader(http.StatusConflict)
		fmt.Fprintf(w, `{"code": %q}`, code)
	}))
	defer node.Close()
	client := New(&config.Inventory{Nodes: []config.Node{{ID: "c01", URL: node.URL}}})
	if err := client.DeleteReplica("c01", 1, 0, 2, 5); err != nil {
		t.Fatalf("the replica of cycle 5 is gone, but: %v", err)
	}
	if client.DeleteReplica("c01", 1, 0, 1, 5) == nil {
		t.Fatal("a fenced request counts as a deletion")
	}
}
