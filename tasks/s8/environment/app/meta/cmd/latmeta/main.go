// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command latmeta is a Lattice FS metadata server.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"lattice.local/meta/internal/admin"
	"lattice.local/meta/internal/inventory"
	"lattice.local/meta/internal/kv"
	"lattice.local/meta/internal/lmp"
	"lattice.local/meta/internal/ns"
)

func main() {
	inventoryPath := flag.String("inventory", "", "inventory JSON file")
	id := flag.String("id", "", "process id from the inventory (meta-N)")
	flag.Parse()
	if *inventoryPath == "" || *id == "" {
		fmt.Fprintln(os.Stderr, "usage: latmeta --inventory FILE --id meta-N")
		os.Exit(2)
	}
	inv, err := inventory.Load(*inventoryPath)
	if err != nil {
		log.Fatalf("latmeta: %v", err)
	}
	self, ok := inv.Find(*id)
	if !ok || self.Role != "meta" {
		log.Fatalf("latmeta: %s is not a meta process of the inventory", *id)
	}
	cluster := kv.NewCluster(inv.ShardAddrs())
	svc := ns.NewService(*id, inv, cluster)
	ln, err := net.Listen("tcp", self.Addr())
	if err != nil {
		log.Fatalf("latmeta: listen %s: %v", self.Addr(), err)
	}
	srv := &http.Server{Addr: self.HTTPAddr(), Handler: admin.New(svc, cluster), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("latmeta: http %s: %v", self.HTTPAddr(), err)
		}
	}()
	go svc.Bootstrap()
	log.Printf("latmeta %s: LMP on %s, http on %s", *id, self.Addr(), self.HTTPAddr())
	lmp.Serve(ln, svc)
}
