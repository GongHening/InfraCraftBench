// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package config loads the cluster inventory shared by every Tidewater process.
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"time"
)

// Node is one inventory entry. Chunk nodes carry a peer_url that 1.4 does not use yet.
type Node struct {
	ID       string          `json:"id"`
	Role     string          `json:"role"`
	Rack     string          `json:"rack"`
	URL      string          `json:"url"`
	PeerURL  string          `json:"peer_url,omitempty"`
	DataDir  string          `json:"data_dir"`
	Features map[string]bool `json:"features,omitempty"`
}

// Inventory is the deployment description written by the operators' tooling.
type Inventory struct {
	Schema    string           `json:"schema"`
	ClusterID string           `json:"cluster_id"`
	AlertURL  string           `json:"alert_url"`
	Config    map[string]int64 `json:"config"`
	Nodes     []Node           `json:"nodes"`
}

// Load reads and validates an inventory file.
func Load(path string) (*Inventory, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var inv Inventory
	if err := json.Unmarshal(raw, &inv); err != nil {
		return nil, fmt.Errorf("inventory %s: %w", path, err)
	}
	if inv.Config == nil {
		inv.Config = map[string]int64{}
	}
	if err := inv.validate(); err != nil {
		return nil, err
	}
	return &inv, nil
}

func (inv *Inventory) validate() error {
	seen := map[string]bool{}
	for _, n := range inv.Nodes {
		if n.ID == "" || n.URL == "" {
			return fmt.Errorf("inventory node without id or url")
		}
		if seen[n.ID] {
			return fmt.Errorf("duplicate inventory node %s", n.ID)
		}
		seen[n.ID] = true
	}
	if len(inv.ByRole("meta")) == 0 {
		return fmt.Errorf("inventory has no meta members")
	}
	return nil
}

// Node looks up an inventory entry by id.
func (inv *Inventory) Node(id string) (Node, bool) {
	for _, n := range inv.Nodes {
		if n.ID == id {
			return n, true
		}
	}
	return Node{}, false
}

// ByRole returns the entries with the given role ordered by id.
func (inv *Inventory) ByRole(role string) []Node {
	var out []Node
	for _, n := range inv.Nodes {
		if n.Role == role {
			out = append(out, n)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Racks lists the racks that contain chunk nodes.
func (inv *Inventory) Racks() []string {
	seen := map[string]bool{}
	var out []string
	for _, n := range inv.ByRole("chunk") {
		if !seen[n.Rack] {
			seen[n.Rack] = true
			out = append(out, n.Rack)
		}
	}
	sort.Strings(out)
	return out
}

// Int returns an integer setting, or def when it is absent.
func (inv *Inventory) Int(key string, def int64) int64 {
	if v, ok := inv.Config[key]; ok {
		return v
	}
	return def
}

// Duration converts a configuration value into a time.Duration.
// Inventory values are written in the unit named by the key suffix.
func (inv *Inventory) Duration(key string, def time.Duration) time.Duration {
	if v, ok := inv.Config[key]; ok {
		return time.Duration(v) * time.Second
	}
	return def
}
