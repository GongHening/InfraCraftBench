// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// bramble-controller announces model versions to node daemons and tracks rollouts.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"bramble/internal/controller"
)

func main() {
	configPath := flag.String("config", "", "rendered controller configuration (JSON)")
	flag.Parse()
	raw, err := os.ReadFile(*configPath)
	if err != nil {
		log.Fatalf("controller: read config: %v", err)
	}
	var cfg controller.Config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		log.Fatalf("controller: parse config: %v", err)
	}
	c, err := controller.New(cfg)
	if err != nil {
		log.Fatalf("controller: %v", err)
	}
	done := make(chan struct{})
	go c.Run(done)
	server := &http.Server{Addr: cfg.Listen, Handler: controller.NewServer(c), ReadHeaderTimeout: 10 * time.Second}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-stop
		close(done)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		server.Shutdown(ctx)
	}()
	log.Printf("controller: listening on %s, %d nodes", cfg.Listen, len(cfg.Nodes))
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("controller: %v", err)
	}
}
