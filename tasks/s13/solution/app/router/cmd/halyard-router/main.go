// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command halyard-router serves the public API and routes requests to engine replicas.
package main

import (
	"context"
	"errors"
	"fmt"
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
	"halyard/router/internal/tmpl"
)

// shutdownTime is what running requests get to finish. The node agent kills the process 5 s after SIGTERM.
const shutdownTime = 4 * time.Second

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	tok, err := simtok.Load(cfg.MergesPath)
	if err != nil {
		return fmt.Errorf("tokenizer: %w", err)
	}
	catalog, err := tmpl.LoadCatalog()
	if err != nil {
		return fmt.Errorf("release catalog: %w", err)
	}
	pool, err := route.NewPool(cfg, catalog)
	if err != nil {
		return err
	}
	digests := route.NewDigestIndex()
	ledger := billing.New(cfg.BillingURL, os.Getenv("HALYARD_INTERNAL_TOKEN"))
	server, err := api.New(cfg, catalog, tok, pool, digests, metrics.New(), ledger)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	digests.Run(ctx, pool, time.Duration(cfg.DigestPollMS)*time.Millisecond)
	go server.WatchReadiness(ctx)

	httpServer := &http.Server{Addr: cfg.Listen, Handler: server.Handler(), ReadHeaderTimeout: 10 * time.Second}
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		<-ctx.Done()
		limit, cancel := context.WithTimeout(context.Background(), shutdownTime)
		defer cancel()
		httpServer.Shutdown(limit)
	}()
	log.Printf("halyard-router listens on %s, %d replicas", cfg.Listen, len(cfg.Replicas))
	if err := httpServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	<-drained
	return nil
}
