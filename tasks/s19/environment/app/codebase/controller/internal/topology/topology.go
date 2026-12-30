// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package topology loads the evaluator- or operator-provided cluster description.
package topology

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
)

// Node is one machine of the cluster.
type Node struct {
	ID      string `json:"id"`
	Role    string `json:"role"`
	Address string `json:"address"`
}

// Topology mirrors the topology file of the node (HERON_TOPOLOGY_FILE).
type Topology struct {
	Nodes         []Node `json:"nodes"`
	ControllerAPI string `json:"controller_api"`
	CkptRoot      string `json:"ckpt_root"`
	Dataset       string `json:"dataset"`
	WorkloadDir   string `json:"workload_dir"`
	Python        string `json:"python"`
	RuntimeLock   string `json:"runtime_lock"`
	AuditSocket   string `json:"audit_socket"`
}

// Load reads and checks a topology file.
func Load(path string) (*Topology, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var t Topology
	if err := json.Unmarshal(data, &t); err != nil {
		return nil, fmt.Errorf("topology %s: %w", path, err)
	}
	if len(t.Workers()) == 0 || t.ControllerAPI == "" {
		return nil, fmt.Errorf("topology %s: no workers or controller_api", path)
	}
	if t.CkptRoot == "" {
		t.CkptRoot = "/shared/ckpt"
	}
	if t.Python == "" {
		t.Python = "/opt/infracraftbench/torch-venv/bin/python"
	}
	return &t, nil
}

// Workers returns the worker nodes ordered by ID.
func (t *Topology) Workers() []Node {
	var out []Node
	for _, n := range t.Nodes {
		if n.Role == "worker" {
			out = append(out, n)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Node returns the node with the given ID.
func (t *Topology) Node(id string) (Node, bool) {
	for _, n := range t.Nodes {
		if n.ID == id {
			return n, true
		}
	}
	return Node{}, false
}
