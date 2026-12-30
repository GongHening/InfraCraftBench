// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command heron-controller runs the Heron job controller.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"heron/internal/controller"
	"heron/internal/topology"
)

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func main() {
	listen := flag.String("listen", ":7400", "public API address")
	stateDir := flag.String("state-dir", "/data/heron/controller", "durable controller state")
	topoPath := flag.String("topology", envOr("HERON_TOPOLOGY_FILE", "/etc/heron-topology.json"), "topology file")
	masterPort := flag.Int("master-port", 29500, "Gloo rendezvous port on the stage-0 node")
	flag.Parse()

	topo, err := topology.Load(*topoPath)
	if err != nil {
		log.Fatalf("topology: %v", err)
	}
	ctrl, err := controller.New(controller.Config{StateDir: *stateDir, Topology: topo, MasterPort: *masterPort})
	if err != nil {
		log.Fatalf("controller: %v", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	server := &http.Server{Addr: *listen, Handler: ctrl.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	go func() {
		ctrl.Recover()
		ctrl.Run(ctx)
	}()
	log.Printf("heron-controller listening on %s", *listen)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
