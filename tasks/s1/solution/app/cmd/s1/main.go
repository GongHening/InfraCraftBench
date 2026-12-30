// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"infracraftbench.local/harborstone/internal/service"
)

func main() {
	config := flag.String("config", "config/local.json", "inventory JSON")
	node := flag.String("node", "g1", "inventory node id")
	flag.Parse()
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	s, err := service.Load(*config, *node)
	if err != nil {
		log.Fatal(err)
	}
	address := os.Getenv("S1_LISTEN_ADDR")
	if address == "" {
		self, err := url.Parse(s.Self.URL)
		if err != nil {
			log.Fatal(err)
		}
		address = self.Host
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatal(err)
	}
	server := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		// Longer than our own clients and common proxies keep a connection. Otherwise a request can
		// arrive just when the connection is closed.
		IdleTimeout: 2 * time.Minute,
	}
	go func() {
		if err := server.Serve(listener); err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	<-stop
	// Finish the requests in progress, and only then close the storage that they use.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		log.Printf("some requests have not finished: %v", err)
		server.Close()
	}
	s.Close()
}
