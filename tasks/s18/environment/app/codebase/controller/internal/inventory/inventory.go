// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package inventory loads the evaluator-provided node inventory.
package inventory

import (
	"encoding/json"
	"fmt"
	"os"
)

// Node is one worker host able to run a single training rank.
type Node struct {
	ID        string `json:"id"`
	Address   string `json:"address"`
	AgentPort int    `json:"agent_port"`
}

// AgentURL is the base URL of the node agent.
func (n Node) AgentURL() string {
	return fmt.Sprintf("http://%s:%d", n.Address, n.AgentPort)
}

// Controller describes the controller endpoint.
type Controller struct {
	ID      string `json:"id"`
	Address string `json:"address"`
	APIPort int    `json:"api_port"`
}

// Inventory is /etc/osprey/inventory.json.
type Inventory struct {
	Controller     Controller `json:"controller"`
	Workers        []Node     `json:"workers"`
	RendezvousPort int        `json:"rendezvous_port"`
}

// ControllerURL is the controller API base URL.
func (inv *Inventory) ControllerURL() string {
	port := inv.Controller.APIPort
	if port == 0 {
		port = 8080
	}
	return fmt.Sprintf("http://%s:%d", inv.Controller.Address, port)
}

// Worker returns the worker with the given ID.
func (inv *Inventory) Worker(id string) (Node, bool) {
	for _, node := range inv.Workers {
		if node.ID == id {
			return node, true
		}
	}
	return Node{}, false
}

// Load reads and defaults an inventory file.
func Load(path string) (*Inventory, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var inv Inventory
	if err := json.Unmarshal(raw, &inv); err != nil {
		return nil, fmt.Errorf("inventory %s: %w", path, err)
	}
	if len(inv.Workers) == 0 {
		return nil, fmt.Errorf("inventory %s lists no workers", path)
	}
	if inv.RendezvousPort == 0 {
		inv.RendezvousPort = 29500
	}
	for i := range inv.Workers {
		if inv.Workers[i].AgentPort == 0 {
			inv.Workers[i].AgentPort = 8081
		}
		if inv.Workers[i].Address == "" {
			inv.Workers[i].Address = inv.Workers[i].ID
		}
	}
	if inv.Controller.Address == "" {
		inv.Controller.Address = "controller"
	}
	return &inv, nil
}
