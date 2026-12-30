// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command tidemeta runs a Tidewater metadata member or the lease witness.
package main

import (
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"tidewater/meta/internal/api"
	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/config"
	"tidewater/meta/internal/migrate"
	"tidewater/meta/internal/repair"
	"tidewater/meta/internal/replication"
	"tidewater/meta/internal/state"
	"tidewater/meta/internal/sweep"
	"tidewater/meta/internal/wal"
	"tidewater/meta/internal/witness"
)

func main() {
	inventory := flag.String("inventory", "", "inventory JSON file")
	nodeID := flag.String("node", "", "inventory id of this member")
	flag.Parse()
	inv, err := config.Load(*inventory)
	if err != nil {
		log.Fatal(err)
	}
	self, ok := inv.Node(*nodeID)
	if !ok {
		log.Fatalf("node %q is not in the inventory", *nodeID)
	}
	addr, err := listenAddress(self.URL)
	if err != nil {
		log.Fatal(err)
	}
	log.SetPrefix(self.ID + " ")
	switch self.Role {
	case "witness":
		srv, err := witness.NewServer(filepath.Join(self.DataDir, "witness"))
		if err != nil {
			log.Fatal(err)
		}
		serve(addr, srv)
	case "meta":
		serve(addr, startMeta(inv, self))
	default:
		log.Fatalf("tidemeta cannot run role %q", self.Role)
	}
}

func startMeta(inv *config.Inventory, self config.Node) http.Handler {
	logw, err := wal.Open(filepath.Join(self.DataDir, "meta"))
	if err != nil {
		log.Fatal(err)
	}
	st := state.New()
	if err := logw.Replay(st.Apply); err != nil {
		log.Fatal(err)
	}
	core := cluster.New(inv, self, st, logw)
	repl, err := replication.New(core)
	if err != nil {
		log.Fatal(err)
	}
	sched := migrate.New(core)
	go sched.Run()
	go repair.New(core).Run()
	go sweep.New(core).Run()
	repl.Start()
	return api.New(core, repl.ServeWAL, sched.Force)
}

// listenAddress binds every interface on the port of the inventory URL.
func listenAddress(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	_, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		return "", err
	}
	return net.JoinHostPort("", port), nil
}

func serve(addr string, h http.Handler) {
	srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 10 * time.Second}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-stop
		srv.Close()
	}()
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
