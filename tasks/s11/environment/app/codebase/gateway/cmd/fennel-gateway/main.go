// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command fennel-gateway serves the public chat completion API and routes requests to engines.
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

	"fennel/gateway/internal/api"
	"fennel/gateway/internal/billing"
	"fennel/gateway/internal/config"
	"fennel/gateway/internal/engine"
	"fennel/gateway/internal/metrics"
	"fennel/gateway/internal/route"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	cfg, err := config.FromEnv()
	if err != nil {
		log.Fatalf("gateway: %v", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	reg := route.NewRegistry(cfg.ControlURL, cfg.InternalToken)
	go reg.Run(ctx, time.Second)
	reporter := billing.NewReporter(cfg.ControlURL, cfg.InternalToken)
	go reporter.Run(ctx)

	server := api.New(cfg, reg, route.NewRouter(reg), engine.NewClient(), reporter, metrics.New())
	httpServer := &http.Server{
		Addr:              cfg.Listen,
		Handler:           server.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdown)
	}()
	log.Printf("gateway: listening on %s (control %s)", cfg.Listen, cfg.ControlURL)
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("gateway: %v", err)
	}
}
