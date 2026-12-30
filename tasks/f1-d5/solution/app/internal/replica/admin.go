// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"time"

	"kvref/internal/raft"
)

// The cluster endpoints of admin.yaml. Every node serves the cluster
// status from its own view; changes go to the leader, and other nodes
// answer 307 with the leader's address, or 503 when they know no leader.

// ClusterStatus is the body of the cluster endpoints.
type ClusterStatus struct {
	Node         string   `json:"node"`
	Role         string   `json:"role"`
	Leader       *string  `json:"leader"`
	Members      []string `json:"members"`
	AppliedIndex uint64   `json:"applied_index"`
	Term         uint64   `json:"term"`
}

// ClusterStatus returns this node's view.
func (n *Node) ClusterStatus() ClusterStatus {
	st := n.status.Load()
	cs := ClusterStatus{Node: n.self, Role: roleName(st.Role), Members: slices.Clone(st.Members),
		AppliedIndex: n.applied.Load(), Term: st.Term}
	if cs.Members == nil {
		cs.Members = []string{}
	}
	if st.Leader != "" {
		l := st.Leader
		cs.Leader = &l
	}
	return cs
}

// RegisterAdmin adds the cluster endpoints to mux.
func (n *Node) RegisterAdmin(mux *http.ServeMux, prefix string) {
	mux.HandleFunc("GET "+prefix+"/cluster", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, n.ClusterStatus())
	})
	mux.HandleFunc("POST "+prefix+"/members", func(w http.ResponseWriter, r *http.Request) {
		node, ok := nodeRef(r)
		if !ok {
			http.Error(w, "malformed body", http.StatusBadRequest)
			return
		}
		if _, known := n.info[node]; !known {
			http.Error(w, "no node of that name in the inventory", http.StatusNotFound)
			return
		}
		if !n.leaderOrRedirect(w, r) {
			return
		}
		n.changeMembers(w, prefix, node, true)
	})
	mux.HandleFunc("DELETE "+prefix+"/members/{node}", func(w http.ResponseWriter, r *http.Request) {
		node := r.PathValue("node")
		if _, known := n.info[node]; !known {
			http.Error(w, "the node is not a member", http.StatusNotFound)
			return
		}
		if !n.leaderOrRedirect(w, r) {
			return
		}
		n.changeMembers(w, prefix, node, false)
	})
	mux.HandleFunc("POST "+prefix+"/leader/transfer", func(w http.ResponseWriter, r *http.Request) {
		t0 := time.Now()
		node, ok := nodeRef(r)
		if !ok {
			http.Error(w, "malformed body", http.StatusBadRequest)
			return
		}
		if _, known := n.info[node]; !known {
			http.Error(w, "the node is not a member", http.StatusNotFound)
			return
		}
		if !n.leaderOrRedirect(w, r) {
			return
		}
		n.transfer(w, node, t0)
	})
}

// nodeRef parses a NodeRef body: exactly {"node": "<string>"}.
func nodeRef(r *http.Request) (string, bool) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
	if err != nil {
		return "", false
	}
	var m map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(body))
	if dec.Decode(&m) != nil || len(m) != 1 {
		return "", false
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return "", false
	}
	raw, ok := m["node"]
	var node string
	if !ok || json.Unmarshal(raw, &node) != nil {
		return "", false
	}
	return node, true
}

// leaderOrRedirect reports whether this node is the leader; otherwise it
// answers 307 to the leader, or 503 when no leader is known.
func (n *Node) leaderOrRedirect(w http.ResponseWriter, r *http.Request) bool {
	st := n.status.Load()
	if st.Role == raft.RoleLeader {
		return true
	}
	if st.Leader != "" && st.Leader != n.self {
		w.Header().Set("Location", "http://"+n.info[st.Leader].Admin+r.URL.RequestURI())
		w.WriteHeader(http.StatusTemporaryRedirect)
		return false
	}
	w.Header().Set("Retry-After", "1")
	http.Error(w, "no leader is known", http.StatusServiceUnavailable)
	return false
}

func (n *Node) changeMembers(w http.ResponseWriter, prefix, node string, add bool) {
	var idx uint64
	var err error
	code := 0
	var wait *commitWait
	ran := n.query(func() {
		if n.r.Soft().Role != raft.RoleLeader {
			code = http.StatusServiceUnavailable
			return
		}
		voters := n.r.Voters()
		member := slices.Contains(voters, node)
		switch {
		case add && member:
			code = http.StatusConflict // already a member
			return
		case !add && !member:
			code = http.StatusNotFound
			return
		case n.r.ConfigBusy():
			code = http.StatusConflict
			return
		case !add && len(voters) == 1:
			code = http.StatusConflict // the only member
			return
		}
		var nv []string
		if add {
			nv = append(voters, node)
		} else {
			for _, v := range voters {
				if v != node {
					nv = append(nv, v)
				}
			}
		}
		idx, err = n.r.ProposeConfig(nv)
		if err != nil {
			code = http.StatusConflict
			return
		}
		wait = &commitWait{index: idx, term: n.r.HardState().Term, done: make(chan bool, 1),
			deadline: time.Now().Add(time.Minute)}
		n.commitWaits = append(n.commitWaits, wait)
	}, 2*time.Second)
	switch {
	case !ran:
		retryLater(w, "the node is busy")
		return
	case code == http.StatusServiceUnavailable:
		retryLater(w, "no leader is known")
		return
	case code != 0:
		http.Error(w, http.StatusText(code), code)
		return
	}
	n.log.Info("membership change proposed", "node", node, "add", add, "index", idx)
	// Proposed but not known to be committed: it may still take effect (admin.yaml, 504).
	select {
	case ok := <-wait.done:
		if !ok {
			http.Error(w, "the change was not committed; it may or may not take effect", http.StatusGatewayTimeout)
			return
		}
	case <-time.After(10 * time.Second):
		http.Error(w, "the change did not commit in time; it may or may not take effect", http.StatusGatewayTimeout)
		return
	}
	n.log.Info("membership change committed", "node", node, "add", add, "index", idx)
	if !add && node == n.self {
		// This leader removed itself and handed leadership over: answer
		// with the view of a remaining member.
		if cs, ok := n.remoteStatus(prefix); ok {
			writeJSON(w, http.StatusOK, cs)
			return
		}
	}
	writeJSON(w, http.StatusOK, n.ClusterStatus())
}

// remoteStatusWait bounds how long a leader that removed itself looks for a
// remaining member's view of the change.
var remoteStatusWait = 3 * time.Second

// remoteStatus fetches the cluster status from a remaining member that no
// longer lists this node, preferring the new leader once it is known. A
// member lists its latest committed configuration, and the new leader learns
// that this node's removal committed only when its own first entry commits:
// until then its view is the one from before the change.
func (n *Node) remoteStatus(prefix string) (ClusterStatus, bool) {
	end := time.Now().Add(remoteStatusWait)
	for time.Now().Before(end) {
		if l := n.status.Load().Leader; l != "" && l != n.self {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for {
		st := n.status.Load()
		targets := []string{}
		if st.Leader != "" && st.Leader != n.self {
			targets = append(targets, st.Leader)
		}
		for _, m := range st.Members {
			if m != n.self && !slices.Contains(targets, m) {
				targets = append(targets, m)
			}
		}
		for _, t := range targets {
			left := time.Until(end)
			if left <= 0 {
				return ClusterStatus{}, false
			}
			cs, ok := fetchStatus("http://"+n.info[t].Admin+prefix+"/cluster", min(time.Second, left))
			if ok && !slices.Contains(cs.Members, n.self) {
				return cs, true
			}
		}
		if time.Until(end) <= 0 {
			return ClusterStatus{}, false
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// fetchStatus reads a cluster status from url.
func fetchStatus(url string, timeout time.Duration) (ClusterStatus, bool) {
	client := &http.Client{Timeout: timeout}
	resp, err := client.Get(url)
	if err != nil {
		return ClusterStatus{}, false
	}
	defer resp.Body.Close()
	var cs ClusterStatus
	if err := json.NewDecoder(resp.Body).Decode(&cs); err != nil || resp.StatusCode != http.StatusOK {
		return ClusterStatus{}, false
	}
	return cs, true
}

func (n *Node) transfer(w http.ResponseWriter, node string, t0 time.Time) {
	deadline := t0.Add(5 * time.Second)
	code := 0
	start := func() bool {
		return n.query(func() {
			switch {
			case n.r.Soft().Role != raft.RoleLeader:
				code = http.StatusServiceUnavailable
			case node == n.self:
				code = http.StatusOK
			case !slices.Contains(n.r.Voters(), node):
				code = http.StatusNotFound
			case n.r.ConfigBusy():
				code = http.StatusConflict
			default:
				if err := n.r.TransferLeader(node); err != nil {
					code = http.StatusConflict
				}
			}
		}, time.Until(deadline))
	}
	if !start() {
		http.Error(w, "the transfer did not complete in time", http.StatusGatewayTimeout)
		return
	}
	switch code {
	case http.StatusOK:
		writeJSON(w, http.StatusOK, n.ClusterStatus())
		return
	case http.StatusServiceUnavailable:
		retryLater(w, "no leader is known")
		return
	case 0:
	default:
		http.Error(w, http.StatusText(code), code)
		return
	}
	n.log.Info("leader transfer started", "to", node)
	started := time.Now()
	for time.Now().Before(deadline) {
		st := n.status.Load()
		if st.Leader == node && st.Role != raft.RoleLeader {
			writeJSON(w, http.StatusOK, n.ClusterStatus())
			return
		}
		if st.Role == raft.RoleLeader && !st.Busy && time.Since(started) > 200*time.Millisecond {
			// The attempt was aborted (the target did not win in time): try again.
			code, started = 0, time.Now()
			if !start() {
				// The queued attempt can still write code after shutdown.
				break
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	http.Error(w, "the transfer did not complete within 5000 ms", http.StatusGatewayTimeout)
}

func retryLater(w http.ResponseWriter, msg string) {
	w.Header().Set("Retry-After", "1")
	http.Error(w, msg, http.StatusServiceUnavailable)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}
