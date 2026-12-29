// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command lf-gateway is one replica of the Lanternfish public API.
package main

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	cfg, err := parseConfig(os.Getenv("LF_GATEWAY_CONFIG"))
	if err != nil {
		log.Fatalf("gateway: %v", err)
	}
	g := NewGateway(cfg)
	go g.keys.PersistLoop(30 * time.Second)
	go g.router.HealthLoop(2 * time.Second)
	server := &http.Server{Addr: cfg.Listen, Handler: g.Routes(), ReadHeaderTimeout: 10 * time.Second}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, os.Interrupt)
	go func() {
		<-stop
		if err := g.keys.Persist(); err != nil {
			log.Printf("gateway: persist key cache: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
	}()
	log.Printf("gateway %s listening on %s with %d engines", cfg.Replica, cfg.Listen, len(cfg.Engines))
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("gateway: %v", err)
	}
}

// Routes is the public mux of a replica.
func (g *Gateway) Routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", g.handleChat)
	mux.HandleFunc("/v1/whoami", g.handleWhoami)
	mux.HandleFunc("/v1/usage", g.handleUsage)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	mux.HandleFunc("/readyz", g.handleReady)
	mux.HandleFunc("/metrics", g.handleMetrics)
	return mux
}

func (g *Gateway) handleReady(w http.ResponseWriter, r *http.Request) {
	if g.router.Healthy() == 0 {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ready": false, "reason": "no healthy engine"})
		return
	}
	response, err := g.keys.client.Get(g.keys.control + "/healthz")
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ready": false, "reason": "control unreachable"})
		return
	}
	response.Body.Close()
	writeJSON(w, http.StatusOK, map[string]any{"ready": true})
}

func (g *Gateway) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	g.metrics.Render(w, g.keys.Size(), g.router.Healthy())
}
