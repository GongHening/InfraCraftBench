// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command wren-coord assigns dataset shards to Wren workers.
//
//	wren-coord serve --listen :7400 --dataset /datasets/wren-corpus-v1 --state-dir /data/wren/coord \
//	                 [--weights web=5,books=3,code=2,forum=2] [--heartbeat-timeout 60s]
//	wren-coord validate --dataset DIR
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
	"strconv"
	"strings"
	"syscall"
	"time"

	"wren/coord/internal/api"
	"wren/coord/internal/manifest"
)

func parseWeights(text string, m *manifest.Manifest) ([]int, error) {
	weights := make([]int, len(m.Sources))
	for i := range weights {
		weights[i] = 1
	}
	if text == "" {
		return weights, nil
	}
	for _, part := range strings.Split(text, ",") {
		name, value, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("weight %q is not name=value", part)
		}
		index, found := m.SourceIndex(strings.TrimSpace(name))
		if !found {
			return nil, fmt.Errorf("unknown source %q", name)
		}
		weight, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil || weight < 0 {
			return nil, fmt.Errorf("bad weight for %s", name)
		}
		weights[index] = weight
	}
	return weights, nil
}

func validate(args []string) int {
	flags := flag.NewFlagSet("validate", flag.ContinueOnError)
	dataset := flags.String("dataset", "", "dataset root containing dataset.json")
	if err := flags.Parse(args); err != nil || *dataset == "" {
		fmt.Fprintln(os.Stderr, "usage: wren-coord validate --dataset DIR")
		return 2
	}
	m, err := manifest.Load(*dataset)
	if err == nil {
		err = m.VerifyFiles()
	}
	if err != nil {
		var invalid *manifest.Error
		if !errors.As(err, &invalid) {
			err = &manifest.Error{Reason: err.Error()}
		}
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	fmt.Printf("ok %s sources=%d shards=%d sha256=%s\n", *dataset, len(m.Sources), m.TotalShards(), m.SHA256)
	return 0
}

func serve(args []string) int {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	listen := flags.String("listen", ":7400", "listen address")
	dataset := flags.String("dataset", "/datasets/wren-corpus-v1", "dataset root")
	stateDir := flags.String("state-dir", "/data/wren/coord", "state directory")
	weightText := flags.String("weights", "", "source weights name=value,...")
	timeout := flags.Duration("heartbeat-timeout", 60*time.Second, "declare a worker lost after this silence")
	perBeat := flags.Int("assign-per-beat", 2, "shards handed out per heartbeat")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	m, err := manifest.Load(*dataset)
	if err != nil {
		log.Print(err)
		return 1
	}
	weights, err := parseWeights(*weightText, m)
	if err != nil {
		log.Print(err)
		return 2
	}
	server, err := api.New(m, weights, *timeout, *perBeat, *stateDir)
	if err != nil {
		log.Print(err)
		return 1
	}
	defer server.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go server.RunExpiry(ctx)
	httpServer := &http.Server{Addr: *listen, Handler: server.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdown)
	}()
	log.Printf("wren-coord serving %s (%d sources, %d shards) on %s", m.SHA256[:12], len(m.Sources), m.TotalShards(), *listen)
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Print(err)
		return 1
	}
	return 0
}

func main() {
	args := os.Args[1:]
	command := "serve"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		command, args = args[0], args[1:]
	}
	switch command {
	case "serve":
		os.Exit(serve(args))
	case "validate":
		os.Exit(validate(args))
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q (serve, validate)\n", command)
		os.Exit(2)
	}
}
