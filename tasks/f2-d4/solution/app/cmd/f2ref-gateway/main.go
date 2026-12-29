// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"f2ref"
	"f2ref/internal/gateway"
	"f2ref/internal/params"
	"f2ref/internal/simtok"
)

func main() {
	llm := flag.String("listen", "", "chat listen address")
	admin := flag.String("admin-listen", "", "admin listen address")
	vocab := flag.String("vocab", ".idd-build/share/simtok-v0.merges", "tokenizer merges")
	flag.Parse()
	p, err := params.Load(f2ref.ParamsJSON)
	if err != nil {
		log.Fatal(err)
	}
	var device struct {
		Device struct {
			BlockTokens int `json:"block_tokens"`
		} `json:"device"`
	}
	var workers []gateway.Worker
	var tenants []gateway.Tenant
	if err = json.Unmarshal(f2ref.ParamsJSON, &device); err != nil {
		log.Fatal(err)
	}
	if err = json.Unmarshal([]byte(os.Getenv("F2REF_WORKERS")), &workers); err != nil {
		log.Fatal(err)
	}
	if err = json.Unmarshal([]byte(os.Getenv("F2REF_TENANTS")), &tenants); err != nil {
		log.Fatal(err)
	}
	tok, err := simtok.Load(*vocab)
	if err != nil {
		log.Fatal(err)
	}
	g, err := gateway.New(p, tok, device.Device.BlockTokens, workers, tenants)
	if err != nil {
		log.Fatal(err)
	}
	chatServer := &http.Server{Handler: g.Chat(), ReadHeaderTimeout: 30 * time.Second}
	adminServer := &http.Server{Handler: g.Admin(), ReadHeaderTimeout: 30 * time.Second}
	chatLn, err := net.Listen("tcp", *llm)
	if err != nil {
		log.Fatal(err)
	}
	adminLn, err := net.Listen("tcp", *admin)
	if err != nil {
		log.Fatal(err)
	}
	fail := make(chan error, 2)
	go func() { fail <- chatServer.Serve(chatLn) }()
	go func() { fail <- adminServer.Serve(adminLn) }()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	select {
	case err := <-fail:
		log.Fatal(fmt.Errorf("gateway listener: %w", err))
	case <-ctx.Done():
	}
	g.BeginShutdown()
	drain, cancel := context.WithTimeout(context.Background(), 54*time.Second)
	defer cancel()
	_ = chatServer.Shutdown(drain)
	_ = adminServer.Shutdown(drain)
}
