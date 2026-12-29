// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command ospreyd runs the Osprey controller or a worker node agent.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"osprey/controller/internal/agent"
	"osprey/controller/internal/api"
	"osprey/controller/internal/ckpt"
	"osprey/controller/internal/inventory"
	"osprey/controller/internal/jobs"
	"osprey/controller/internal/launch"
	"osprey/controller/internal/metrics"
)

func main() {
	mode := flag.String("mode", "controller", "controller or agent")
	listen := flag.String("listen", ":8080", "listen address")
	inventoryPath := flag.String("inventory", "/etc/osprey/inventory.json", "node inventory")
	stateDir := flag.String("state-dir", "/data/osprey/controller", "controller state directory")
	ckptRoot := flag.String("ckpt-root", "/shared/osprey/checkpoints", "shared checkpoint root")
	nodeID := flag.String("node-id", "", "worker node id (agent mode)")
	python := flag.String("python", "/opt/infracraftbench/torch-venv/bin/python", "training interpreter")
	workload := flag.String("workload", "/opt/osprey/workload", "immutable workload directory")
	appRoot := flag.String("app-root", "/opt/app", "installed application root")
	dataDir := flag.String("data-dir", "/data/osprey", "node-local data directory")
	ckptdSocket := flag.String("ckptd-socket", "/tmp/osprey/ckptd.sock", "ckptd socket path")
	flag.Parse()

	inv, err := inventory.Load(*inventoryPath)
	if err != nil {
		log.Fatalf("inventory: %v", err)
	}
	var handler http.Handler
	stop := make(chan struct{})
	switch *mode {
	case "controller":
		store, err := jobs.Open(*stateDir)
		if err != nil {
			log.Fatalf("job store: %v", err)
		}
		registry := metrics.NewRegistry()
		catalog := ckpt.NewCatalog(*ckptRoot)
		launcher := launch.New(store, catalog, inv, registry)
		retention := ckpt.NewRetention(catalog, func() map[string]int {
			keep := map[string]int{}
			for _, job := range store.List() {
				if job.State == jobs.Running || job.State == jobs.Completed {
					keep[job.ID] = job.Spec.Checkpoint.KeepLast
				}
			}
			return keep
		}, 30*time.Second)
		go launcher.Monitor(stop)
		go retention.Run(stop)
		handler = api.New(store, launcher, catalog, registry, inv).Handler()
	case "agent":
		if *nodeID == "" {
			log.Fatal("agent mode requires -node-id")
		}
		if _, ok := inv.Worker(*nodeID); !ok {
			log.Fatalf("node %s is not in the inventory", *nodeID)
		}
		handler = agent.New(agent.Config{NodeID: *nodeID, Python: *python, Workload: *workload, AppRoot: *appRoot,
			DataDir: *dataDir, CkptRoot: *ckptRoot, CkptdSocket: *ckptdSocket,
			ControllerURL: inv.ControllerURL()}).Handler()
	default:
		log.Fatalf("unknown mode %q", *mode)
	}

	server := &http.Server{Addr: *listen, Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-signals
		close(stop)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			log.Printf("shutdown: %v", err)
		}
	}()
	log.Printf("ospreyd %s listening on %s", *mode, *listen)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("serve: %v", err)
	}
}
