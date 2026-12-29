// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command heron-agent runs the per-worker stage agent.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"heron/internal/agent"
	"heron/internal/agentapi"
	"heron/internal/topology"
)

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func main() {
	nodeID := flag.String("node", os.Getenv("HERON_NODE_ID"), "worker node ID")
	topoPath := flag.String("topology", envOr("HERON_TOPOLOGY_FILE", "/run/heron/topology.json"), "topology file")
	stateDir := flag.String("state-dir", "/data/heron/agent", "local agent state")
	trainerDir := flag.String("trainer-dir", "/opt/app/codebase/trainer", "root of the heron Python package")
	watchdogBin := flag.String("watchdog", "/opt/app/build/bin/heron-watchdog", "watchdog sidecar binary")
	hangThreshold := flag.Duration("hang-threshold", 30*time.Second, "stall duration treated as a hang")
	stallTimeout := flag.Duration("stall-timeout", 30*time.Second, "watchdog stall timeout")
	flag.Parse()
	if *nodeID == "" {
		log.Fatal("--node or HERON_NODE_ID is required")
	}
	topo, err := topology.Load(*topoPath)
	if err != nil {
		log.Fatalf("topology: %v", err)
	}
	a := agent.New(agent.Config{NodeID: *nodeID, StateDir: *stateDir, Topology: topo, TrainerDir: *trainerDir,
		WatchdogBin: *watchdogBin, HangThreshold: *hangThreshold, StallTimeout: *stallTimeout})
	server := &http.Server{Addr: fmt.Sprintf(":%d", agentapi.AgentPort), Handler: a.Handler(),
		ReadHeaderTimeout: 5 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	go func() {
		<-ctx.Done()
		a.StopAll()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	log.Printf("heron-agent %s listening on %s", *nodeID, server.Addr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
