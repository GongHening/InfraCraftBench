// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command halyard-router serves the public API and routes requests to engine replicas.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"halyard/router/internal/api"
	"halyard/router/internal/billing"
	"halyard/router/internal/config"
	"halyard/router/internal/metrics"
	"halyard/router/internal/route"
	"halyard/router/internal/simtok"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	if path := os.Getenv("HALYARD_SIMTOK_MERGES"); path != "" {
		cfg.MergesPath = path
	}
	tok, err := simtok.Load(cfg.MergesPath)
	if err != nil {
		log.Fatalf("tokenizer: %v", err)
	}
	pool := route.NewPool(cfg)
	digests := route.NewDigestIndex()
	reg := metrics.New()
	server := api.New(cfg, tok, pool, digests, reg, billing.New(cfg.BillingURL, os.Getenv("HALYARD_INTERNAL_TOKEN")))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	go digests.Run(ctx, pool, time.Duration(cfg.DigestPollMS)*time.Millisecond)
	go server.WatchReadiness(ctx)

	httpServer := &http.Server{Addr: cfg.Listen, Handler: server.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		httpServer.Shutdown(shutdown)
	}()
	log.Printf("halyard-router listening on %s with %d replicas", cfg.Listen, len(cfg.Replicas))
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
