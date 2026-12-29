package main

import (
	"context"
	"crypto/subtle"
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
	"strconv"
	"syscall"
	"time"

	"kvref/internal/proto"
	"kvref/internal/server"
)

var releaseVersion = "2"
var binaryVersion = 2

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
		log: server.NewLogger("shardkv", name), meters: server.NewMetrics("kv_", "op", "code", 5)}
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
	gateways := make(map[string]bool)
	for _, id := range inventory.Gateways {
		if _, storageRole := s.hosts[id]; id == "" || storageRole || gateways[id] {
			return nil, fmt.Errorf("invalid or duplicate gateway identity %q", id)
		}
		gateways[id] = true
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

type adminCredentials struct {
	Health   string `json:"health_token"`
	Operator string `json:"operator_token"`
}

func (c adminCredentials) authorize(next http.Handler) http.Handler {
	if c.Health == "" && c.Operator == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		supplied := []byte(r.Header.Get("Authorization"))
		operator := subtle.ConstantTimeCompare(supplied, []byte("Bearer "+c.Operator)) == 1
		health := subtle.ConstantTimeCompare(supplied, []byte("Bearer "+c.Health)) == 1
		if !operator && !(health && (r.URL.Path == "/readyz" || r.URL.Path == "/livez" || r.URL.Path == "/healthz")) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Service) serve(ctx context.Context, credentials adminCredentials) error {
	if err := os.MkdirAll(s.dir, 0755); err != nil {
		return err
	}
	peer, err := net.Listen("tcp", net.JoinHostPort(s.bind, "8050"))
	if err != nil {
		return err
	}
	defer peer.Close()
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
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, g := range s.groups {
			g.node.Stop()
		}
	}()

	go rpcServer.Accept(s.secureRPC(peer))
	handler := http.NewServeMux()
	live := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }
	handler.HandleFunc("GET /healthz", live)
	handler.HandleFunc("GET /livez", live)
	handler.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !s.ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	handler.HandleFunc("GET /admin/v1/version", func(w http.ResponseWriter, _ *http.Request) {
		writeAdminJSON(w, http.StatusOK, map[string]int{"binary_version": binaryVersion})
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
	defer s.closeClients()
	admin := &http.Server{Handler: credentials.authorize(handler), ReadHeaderTimeout: 5 * time.Second}
	listener, err := net.Listen("tcp", net.JoinHostPort(s.bind, "8000"))
	if err != nil {
		return err
	}
	adminErrors := make(chan error, 1)
	go func() { adminErrors <- admin.Serve(listener) }()
	refreshDone := make(chan struct{})
	go func() {
		defer close(refreshDone)
		s.refresh(ctx)
	}()
	var hotDone chan struct{}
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
	s.ready.Store(false)
	close(s.stopping)
	peer.Close()
	admin.Close()
	<-refreshDone
	if hotDone != nil {
		<-hotDone
	}
	return outcome
}

func (s *Service) closeClients() {
	for _, listener := range s.listeners {
		listener.Close()
	}
	each := func(f func(net.Conn)) {
		s.kvMu.Lock()
		defer s.kvMu.Unlock()
		for conn := range s.kvConns {
			f(conn)
		}
	}
	// Requests that arrived before the signal are still answered: reading ends
	// shortly, and serveKVP writes the pending responses before it closes.
	each(func(conn net.Conn) { conn.SetReadDeadline(time.Now().Add(250 * time.Millisecond)) })
	force := time.AfterFunc(2*time.Second, func() { each(func(conn net.Conn) { conn.Close() }) })
	s.kvWG.Wait()
	force.Stop()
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
	operations := make([]publicOperation, 0, len(table.Ops))
	for _, op := range table.Ops {
		operations = append(operations, operationStatus(op))
	}
	writeAdminJSON(w, http.StatusOK, struct {
		Epoch      uint64            `json:"epoch,string"`
		Shards     []Shard           `json:"shards"`
		Nodes      []Placement       `json:"nodes"`
		Operations []publicOperation `json:"operations"`
	}{table.Epoch, table.Shards, table.Nodes, operations})
}

func main() {
	inventory := flag.String("inventory", "", "D5 node inventory")
	schema := flag.String("kvp", "", "D5 KVP wire schema")
	name := flag.String("node", "", "logical node ID")
	dir := flag.String("data-dir", "", "node-local persistent directory")
	bind := flag.String("bind", "", "local listener address (defaults to inventory address)")
	creds := flag.String("admin-credentials", "", "optional D6 runtime inventory with health/operator keys")
	tlsDir := flag.String("tls-dir", "", "optional mutual TLS credential directory for internal listeners")
	waitForReplay := flag.Bool("wait-for-replay", false, "delay initial readiness until local voters have replayed committed data")
	versionOnly := flag.Bool("binary-version", false, "print embedded storage release")
	materialized := flag.Bool("materialized-keys", false, "route private D6 storage records by their logical keys")
	flag.Parse()
	version, err := strconv.Atoi(releaseVersion)
	if err != nil || (version != 1 && version != 2) {
		fmt.Fprintln(os.Stderr, "invalid embedded release")
		os.Exit(1)
	}
	binaryVersion = version
	if *versionOnly {
		fmt.Println(binaryVersion)
		return
	}

	if *inventory == "" || *schema == "" || *name == "" || *dir == "" {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	s, err := loadService(*inventory, *schema, *name, *dir, *bind)
	var credentials adminCredentials
	if err == nil && *creds != "" {
		var raw []byte
		raw, err = os.ReadFile(*creds)
		if err == nil {
			err = json.Unmarshal(raw, &credentials)
		}
		if err == nil && (credentials.Health == "" || credentials.Operator == "") {
			err = errors.New("missing health or operator credential")
		}
	}
	if err == nil {
		s.transport, err = loadTransport(*tlsDir)
	}
	if err == nil && *materialized {
		if s.transport == nil {
			err = errors.New("materialized keys require private authenticated transport")
		} else {
			s.materializedKeys = true
		}
	}
	if err == nil {
		s.waitForReplay = *waitForReplay
		err = s.serve(ctx, credentials)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
