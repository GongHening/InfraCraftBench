// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package inventory loads the deployment inventory shared by all Lattice processes.
package inventory

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
)

// Process is one inventory entry.
type Process struct {
	ID       string `json:"id"`
	Role     string `json:"role"`
	Host     string `json:"host"`
	Port     int    `json:"port"`
	HTTPPort int    `json:"http_port"`
	DataDir  string `json:"data_dir"`
	Volume   string `json:"volume"`
	Shard    int    `json:"shard"`
	Replica  int    `json:"replica"`
}

// Params are cluster-wide tunables. Field names follow the v0.6 metadata
// config file, which predates the shared inventory.
type Params struct {
	LeaseMs      int64 `json:"lease_ms"`
	LeaseGraceMs int64 `json:"lease_grace_ms"`
	ChunkSize    int64 `json:"chunk_size"`
	Replication  int   `json:"replication"`
	Shards       int   `json:"shards"`
	DeadlineMs   int64 `json:"deadline_ms"`
}

// Inventory is the parsed inventory file.
type Inventory struct {
	Schema    string    `json:"schema"`
	ClusterID string    `json:"cluster_id"`
	Params    Params    `json:"params"`
	Processes []Process `json:"processes"`
}

// Load reads and validates an inventory file, filling defaults.
func Load(path string) (*Inventory, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var inv Inventory
	if err := json.Unmarshal(data, &inv); err != nil {
		return nil, fmt.Errorf("inventory %s: %w", path, err)
	}
	if inv.Params.LeaseMs <= 0 {
		inv.Params.LeaseMs = 10000
	}
	if inv.Params.LeaseGraceMs <= 0 {
		inv.Params.LeaseGraceMs = 5000
	}
	if inv.Params.ChunkSize <= 0 {
		inv.Params.ChunkSize = 4 << 20
	}
	if inv.Params.Replication <= 0 {
		inv.Params.Replication = 3
	}
	if inv.Params.Shards <= 0 {
		inv.Params.Shards = 4
	}
	if inv.Params.DeadlineMs <= 0 {
		inv.Params.DeadlineMs = 10000
	}
	if len(inv.Role("kv")) != inv.Params.Shards*3 {
		return nil, fmt.Errorf("inventory %s: expected %d kv processes", path, inv.Params.Shards*3)
	}
	return &inv, nil
}

// Find returns the process with the given id.
func (inv *Inventory) Find(id string) (Process, bool) {
	for _, p := range inv.Processes {
		if p.ID == id {
			return p, true
		}
	}
	return Process{}, false
}

// Role lists processes of one role sorted by id.
func (inv *Inventory) Role(role string) []Process {
	var out []Process
	for _, p := range inv.Processes {
		if p.Role == role {
			out = append(out, p)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// ShardAddrs returns, for each shard, the replica addresses indexed by replica number.
func (inv *Inventory) ShardAddrs() [][]string {
	out := make([][]string, inv.Params.Shards)
	for i := range out {
		out[i] = make([]string, 3)
	}
	for _, p := range inv.Role("kv") {
		if p.Shard >= 0 && p.Shard < len(out) && p.Replica >= 0 && p.Replica < 3 {
			out[p.Shard][p.Replica] = p.Addr()
		}
	}
	return out
}

// Addr is the service address of a process.
func (p Process) Addr() string {
	return net.JoinHostPort(p.Host, strconv.Itoa(p.Port))
}

// HTTPAddr is the HTTP address of a process.
func (p Process) HTTPAddr() string {
	return net.JoinHostPort(p.Host, strconv.Itoa(p.HTTPPort))
}
