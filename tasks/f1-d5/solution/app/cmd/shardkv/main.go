package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"

	"kvref/internal/proto"
	"kvref/internal/raftlog"
	"kvref/internal/replica"
	"kvref/internal/server"
)

func loadService(inventoryPath, schemaPath, name, dir, bind string) (*Service, error) {
	raw, err := os.ReadFile(inventoryPath)
	if err != nil {
		return nil, err
	}
	var inventory Inventory
	if err := json.Unmarshal(raw, &inventory); err != nil {
		return nil, err
	}
	raw, err = os.ReadFile(schemaPath)
	if err != nil {
		return nil, err
	}
	schema, err := proto.Load(raw)
	if err != nil {
		return nil, err
	}
	s := &Service{inv: inventory, dir: dir, schema: schema, hosts: make(map[string]Host),
		groups: make(map[string]*group), unreachable: make(map[string]time.Time), kvConns: make(map[net.Conn]struct{}),
		stopping: make(chan struct{}),
		log:      server.NewLogger("shardkv", name), meters: server.NewMetrics("kv_", "op", "code", 5)}
	s.meters.SetCluster("peer", s.clusterGauges)
	for _, host := range inventory.Nodes {
		if _, exists := s.hosts[host.ID]; exists || host.ID == "" || host.Address == "" || host.Zone == "" {
			return nil, fmt.Errorf("invalid or duplicate host %q", host.ID)
		}
		s.hosts[host.ID] = host
		switch host.Role {
		case "control":
			s.controls = append(s.controls, host.ID)
		case "data":
			s.data = append(s.data, host.ID)
		default:
			return nil, fmt.Errorf("unknown role for %q", host.ID)
		}
	}
	var exists bool
	s.self, exists = s.hosts[name]
	if !exists {
		return nil, fmt.Errorf("node %q does not exist in inventory", name)
	}
	s.bind = s.self.Address
	if bind != "" {
		s.bind = bind
	}
	cfg := inventory.Config
	if len(s.controls) != 3 || len(s.data) != 5 || len(cfg.Active) < 3 || cfg.Initial < 4 || cfg.Initial > 256 || cfg.Capacity <= 0 ||
		(cfg.Sync != "always" && cfg.Sync != "batch") {
		return nil, errors.New("invalid initial cluster configuration")
	}
	active := make(map[string]bool)
	for _, id := range cfg.Active {
		if !slices.Contains(s.data, id) || active[id] {
			return nil, errors.New("active nodes must be distinct data nodes")
		}
		active[id] = true
	}
	for _, shard := range s.initial().Shards {
		if !s.zones(shard.Replicas) {
			return nil, errors.New("initial replicas must span two zones")
		}
	}
	return s, nil
}

func (s *Service) serve(ctx context.Context) error {
	if err := os.MkdirAll(s.dir, 0755); err != nil {
		return err
	}
	clock, err := replica.OpenClock(s.dir)
	if err != nil {
		var damaged *raftlog.CorruptionError
		if errors.As(err, &damaged) {
			s.log.Event("error", "corruption_detected", damaged.Why, "file", damaged.File, "offset", damaged.Offset)
			os.Exit(3)
		}
		return err
	}
	s.clock = clock
	peer, err := net.Listen("tcp", net.JoinHostPort(s.bind, "8050"))
	if err != nil {
		return err
	}
	defer peer.Close()
	raftListener, err := net.Listen("tcp", net.JoinHostPort(s.bind, "11000"))
	if err != nil {
		return err
	}
	defer raftListener.Close()
	go replica.ServeGroups(raftListener, func(id string) *replica.Node {
		if g := s.local(id); g != nil {
			return g.node
		}
		return nil
	})
	rpcServer := rpc.NewServer()
	if err := rpcServer.RegisterName("Storage", &Internal{s}); err != nil {
		return err
	}
	initial := s.initial()
	if s.self.Role == "control" {
		s.catalog, err = s.open(Shard{ID: "catalog", Replicas: s.controls})
		if err != nil {
			return err
		}
	} else {
		defs := make(map[string]Shard)
		for _, shard := range initial.Shards {
			if slices.Contains(shard.Replicas, s.self.ID) {
				defs[shard.ID] = shard
			}
		}
		saved, err := filepath.Glob(filepath.Join(s.dir, "s*", "group.json"))
		if err != nil {
			return err
		}
		for _, path := range saved {
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			var shard Shard
			if err := json.Unmarshal(raw, &shard); err != nil {
				return err
			}
			defs[shard.ID] = shard
		}
		for _, shard := range defs {
			if _, err := s.open(shard); err != nil {
				return err
			}
		}
	}
	var refreshDone, hotDone chan struct{}
	var admin *http.Server
	defer func() {
		s.ready.Store(false)
		close(s.stopping)
		peer.Close()
		s.shutdown(admin, refreshDone, hotDone)
	}()

	go rpcServer.Accept(peer)
	handler := http.NewServeMux()
	live := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }
	handler.HandleFunc("GET /healthz", live)
	handler.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !s.ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	handler.HandleFunc("GET /metrics", s.serveMetrics)
	if s.self.Role == "control" {
		s.registerPlacement(handler)
	} else {
		s.registerDataAdmin(handler)
		if err := s.listen("7001", false); err != nil {
			return err
		}
		if err := s.listen("7000", true); err != nil {
			return err
		}
	}
	admin = &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	listener, err := net.Listen("tcp", net.JoinHostPort(s.bind, "8000"))
	if err != nil {
		return err
	}
	adminErrors := make(chan error, 1)
	go func() { adminErrors <- admin.Serve(listener) }()
	refreshDone = make(chan struct{})
	go func() {
		defer close(refreshDone)
		s.refresh(ctx)
	}()
	if s.self.Role == "data" && s.inv.Config.AutoSplit {
		hotDone = make(chan struct{})
		go func() {
			defer close(hotDone)
			s.measureShardTraffic()
		}()
	}
	var outcome error
	select {
	case <-ctx.Done():
	case outcome = <-adminErrors:
	}
	return outcome
}

// A catalog refresh may still be waiting for a remote split. Stop accepting
// clients immediately and share the shutdown deadline across all groups.
func (s *Service) shutdown(admin *http.Server, refreshDone, hotDone <-chan struct{}) {
	deadline := time.NewTimer(4800 * time.Millisecond)
	defer deadline.Stop()
	for _, listener := range s.listeners {
		listener.Close()
	}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		if admin != nil {
			admin.Close()
		}
		s.drainClients()
		var stopping sync.WaitGroup
		s.mu.RLock()
		for _, g := range s.groups {
			stopping.Go(g.node.Stop)
		}
		s.mu.RUnlock()
		stopping.Wait()
		s.kvWG.Wait()
		if refreshDone != nil {
			<-refreshDone
		}
		if hotDone != nil {
			<-hotDone
		}
	}()
	select {
	case <-finished:
	case <-deadline.C:
		// Leave time for main to return within the five-second budget.
	}
}

const drainReadIdle = 250 * time.Millisecond

func (s *Service) drainClients() {
	// Accept may have returned just before Close. Let the listener register
	// that connection before setting deadlines and waiting for workers.
	s.acceptWG.Wait()
	each := func(f func(net.Conn)) {
		s.kvMu.Lock()
		defer s.kvMu.Unlock()
		for conn := range s.kvConns {
			f(conn)
		}
	}
	// Wake blocked readers. Active connections refresh the idle deadline as
	// they consume queued frames, subject to the shared drain limit below.
	s.draining.Store(true)
	each(func(conn net.Conn) { conn.SetReadDeadline(time.Now().Add(drainReadIdle)) })
	drained := make(chan struct{})
	go func() {
		s.kvWG.Wait()
		close(drained)
	}()
	select {
	case <-drained:
	case <-time.After(2 * time.Second):
		each(func(conn net.Conn) { conn.Close() })
	}
	s.peers.Range(func(_, client any) bool {
		client.(*rpc.Client).Close()
		return true
	})
}

func (s *Service) measureShardTraffic() {
	interval := time.NewTicker(time.Second)
	defer interval.Stop()
	for {
		select {
		case <-s.stopping:
			return
		case <-interval.C:
		}
		s.mu.RLock()
		for _, g := range s.groups {
			ops := g.ops.Swap(0)
			leading, _ := g.node.Leading()
			if leading && ops > s.inv.Config.HotOps {
				g.hot.Add(1)
			} else {
				g.hot.Store(0)
			}
		}
		s.mu.RUnlock()
	}
}

// A published split permanently retires the parent ID. The children already
// have durable copies, so the former parent's WAL and snapshots can be removed.
func (s *Service) discardSplitParents(table *Table) {
	for _, operation := range table.Ops {
		if operation.Kind != "split" || operation.State != "done" || table.shard(operation.Parent) != nil {
			continue
		}
		s.mu.Lock()
		parent := s.groups[operation.Parent]
		delete(s.groups, operation.Parent)
		s.mu.Unlock()
		if parent == nil {
			continue
		}
		go func() {
			if err := parent.node.Discard(); err != nil {
				s.log.Event("warn", "split_parent_cleanup_failed", err.Error(), "shard", parent.def.ID)
			}
		}()
	}
}

func (s *Service) localReplayed(shard Shard, leaderApplied uint64) bool {
	local := s.local(shard.ID)
	if local == nil {
		return false
	}
	committed, ok := local.node.CommittedIndex()
	applied := local.node.Applied()
	return ok && applied >= committed && applied >= leaderApplied
}

func (s *Service) refresh(ctx context.Context) {
	replayed := !s.waitForReplay
	ticker := time.NewTicker(400 * time.Millisecond)
	defer ticker.Stop()
	for {
		table := s.current(true)
		ready := table != nil
		if ready {
			if s.self.Role == "data" {
				s.discardSplitParents(table)
			}
			for _, shard := range table.Shards {
				_, leader, err := s.leader(shard)
				expectLocal := !replayed && s.catalog == nil && slices.Contains(shard.Replicas, s.self.ID)
				if err != nil || (expectLocal && !s.localReplayed(shard, leader.Applied)) {
					ready = false
					break
				}
			}
		}
		if ready && !replayed && s.catalog != nil {
			_, leader, err := s.leader(s.catalog.def)
			ready = err == nil && s.localReplayed(s.catalog.def, leader.Applied)
		}
		replayed = replayed || ready
		select {
		case <-s.stopping:
			return
		default:
		}
		s.ready.Store(ready)
		if ready && s.catalog != nil {
			s.reconcile()
		}
		select {
		case <-ctx.Done():
			return
		case <-s.stopping:
			return
		case <-ticker.C:
		}
	}
}

func (s *Service) serveShards(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	table, _, err := s.fetchCatalog()
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(map[string]APIError{
			"error": {Code: "UNAVAILABLE", Message: "control quorum unavailable", Retryable: true},
		})
		return
	}
	operations := make([]string, 0, len(table.Ops))
	for _, op := range table.Ops {
		operations = append(operations, op.ID)
	}
	writeAdminJSON(w, http.StatusOK, struct {
		Epoch      uint64      `json:"epoch,string"`
		Shards     []Shard     `json:"shards"`
		Nodes      []Placement `json:"nodes"`
		Operations []string    `json:"operations"`
	}{table.Epoch, table.Shards, table.Nodes, operations})
}

func main() {
	inventory := flag.String("inventory", "", "D5 node inventory")
	schema := flag.String("kvp", "", "D5 KVP wire schema")
	name := flag.String("node", "", "logical node ID")
	dir := flag.String("data-dir", "", "node-local persistent directory")
	bind := flag.String("bind", "", "local listener address (defaults to inventory address)")
	waitForReplay := flag.Bool("wait-for-replay", false, "delay initial readiness until local voters have replayed committed data")
	flag.Parse()
	if *inventory == "" || *schema == "" || *name == "" || *dir == "" {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	s, err := loadService(*inventory, *schema, *name, *dir, *bind)
	if err == nil {
		s.waitForReplay = *waitForReplay
		err = s.serve(ctx)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
