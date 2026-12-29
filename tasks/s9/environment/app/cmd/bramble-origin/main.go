// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// bramble-origin serves versioned model weight files to the node daemons.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"bramble/internal/origin"
)

func main() {
	configPath := flag.String("config", "", "rendered origin configuration (JSON)")
	flag.Parse()
	if *configPath == "" {
		log.Fatal("origin: --config is required")
	}
	raw, err := os.ReadFile(*configPath)
	if err != nil {
		log.Fatalf("origin: read config: %v", err)
	}
	var cfg origin.Config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		log.Fatalf("origin: parse config: %v", err)
	}
	token := ""
	if cfg.AdminTokenFile != "" {
		data, err := os.ReadFile(cfg.AdminTokenFile)
		if err != nil {
			log.Fatalf("origin: admin token: %v", err)
		}
		token = strings.TrimRight(string(data), "\r\n")
	}
	store, err := origin.OpenStore(cfg.DataDir)
	if err != nil {
		log.Fatalf("origin: store: %v", err)
	}
	server := &http.Server{
		Addr:              cfg.Listen,
		Handler:           origin.NewServer(cfg, store, token),
		ReadHeaderTimeout: 10 * time.Second,
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-stop
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		server.Shutdown(ctx)
	}()
	log.Printf("origin: listening on %s (data %s, egress cap %.1f MiB/s per response)", cfg.Listen, cfg.DataDir, cfg.MaxEgressMB)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("origin: %v", err)
	}
}
