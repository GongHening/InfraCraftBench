// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command osprey-agent runs the rank process of a worker node on behalf of the controller.
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"time"

	"osprey/controller/internal/agent"
	"osprey/controller/internal/inventory"
)

func main() {
	inventoryPath := flag.String("inventory", "/etc/osprey/inventory.json", "node inventory")
	nodeID := flag.String("node-id", "", "id of this worker in the inventory")
	python := flag.String("python", "/opt/infracraftbench/torch-venv/bin/python", "training interpreter")
	workload := flag.String("workload", "/opt/osprey/workload", "immutable workload directory")
	appRoot := flag.String("app-root", "/opt/app", "installed application root")
	dataDir := flag.String("data-dir", "/data/osprey", "node-local data directory")
	ckptRoot := flag.String("ckpt-root", "/shared/osprey/ckpt", "shared checkpoint root")
	flag.Parse()

	inv, err := inventory.Load(*inventoryPath)
	if err != nil {
		log.Fatalf("inventory: %v", err)
	}
	node, ok := inv.Worker(*nodeID)
	if !ok {
		log.Fatalf("node %q is not in the inventory", *nodeID)
	}
	a := agent.New(agent.Config{NodeID: node.ID, Python: *python, Workload: *workload, AppRoot: *appRoot,
		DataDir: *dataDir, CkptRoot: *ckptRoot, ControllerURL: inv.ControllerURL()})
	if err := a.Reclaim(); err != nil {
		log.Fatalf("ranks of a previous agent: %v", err)
	}
	server := &http.Server{Addr: fmt.Sprintf(":%d", node.AgentPort), Handler: a.Handler(),
		ReadHeaderTimeout: 10 * time.Second}
	log.Printf("agent of %s listens on %s", node.ID, server.Addr)
	log.Fatal(server.ListenAndServe())
}
