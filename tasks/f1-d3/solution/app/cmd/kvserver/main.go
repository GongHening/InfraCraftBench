// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command kvserver is the InfraCraftBench F1 reference server.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"kvref"
	"kvref/internal/engine"
	"kvref/internal/persist"
	"kvref/internal/proto"
	"kvref/internal/raft"
	"kvref/internal/raftlog"
	"kvref/internal/replica"
	"kvref/internal/server"
)

type variantParams struct {
	Depth  int `json:"depth"`
	Params struct {
		Observability struct {
			MetricPrefix string `json:"metric_prefix"`
			LabelOp      string `json:"label_op"`
			LabelCode    string `json:"label_code"`
			LabelPeer    string `json:"label_peer"`
		} `json:"observability"`
		Admin struct {
			Prefix string `json:"prefix"`
		} `json:"admin"`
	} `json:"params"`
}

func main() {
	kvAddr := flag.String("listen-kv", "127.0.0.1:7400", "KVP listen address")
	adminAddr := flag.String("listen-admin", "127.0.0.1:7401", "admin HTTP listen address")
	capacity := flag.Int64("capacity-bytes", 1<<30, "capacity budget (kvp.md 1.7)")
	dataDir := flag.String("data-dir", os.Getenv("IDD_DATA_DIR"), "persistent state (crash-recovery tasks)")
	syncMode := flag.String("sync", "always", "always | batch (crash-recovery tasks)")
	nodeName := flag.String("node", os.Getenv("IDD_NODE"), "this node's name (replicated tasks)")
	kvAddrs := flag.String("kv-addrs", "", "name=host:port,... KVP address of every node (replicated tasks)")
	adminAddrs := flag.String("admin-addrs", "", "name=host:port,... admin address of every node (replicated tasks)")
	peerAddrs := flag.String("peer-addrs", "", "name=host:port,... peer address of every node (replicated tasks)")
	members := flag.String("members", "", "comma-separated initial members (replicated tasks)")
	flag.Parse()

	log := server.NewLogger("kv", os.Getenv("IDD_NODE"))
	schema, err := proto.Load(kvref.KVPJSON)
	if err != nil {
		fail(log, "loading kvp.json", err)
	}
	var vp variantParams
	if err := json.Unmarshal(kvref.ParamsJSON, &vp); err != nil {
		fail(log, "loading params.json", err)
	}
	if os.Getenv("GOMEMLIMIT") == "" {
		debug.SetMemoryLimit(*capacity + memoryHeadroom(vp.Depth))
	}

	eng := engine.New(*capacity)
	if vp.Depth < 4 {
		eng.OwnValues() // the snapshots of a replicated task read values after the engine's lock is released
	}
	metrics := server.NewMetrics(vp.Params.Observability.MetricPrefix, vp.Params.Observability.LabelOp,
		vp.Params.Observability.LabelCode, vp.Depth)
	cfg := server.Config{Schema: schema, Engine: eng, Metrics: metrics, ServerName: "kvref", Log: log}
	var recovered atomic.Pointer[persist.Store] // nil until recovery has finished
	if vp.Depth == 3 {
		// Set before the KVP port opens, so every response sees it.
		cfg.Durable = func(lsn uint64) { recovered.Load().WAL.WaitDurable(lsn) }
		cfg.DurableLSN = func() uint64 { return recovered.Load().WAL.DurableLSN() }
		cfg.LastLSN = func() uint64 { return recovered.Load().WAL.LastLSN() }
	}
	var node *replica.Node
	if vp.Depth >= 4 {
		cfg.Cluster = cluster{&node}
		cfg.ServerName = "kvref-" + *nodeName
	}
	srv := server.New(cfg)
	admin := &server.Admin{S: srv, Prefix: vp.Params.Admin.Prefix}
	var clusterMux atomic.Pointer[http.ServeMux]
	if vp.Depth >= 4 {
		prefix := vp.Params.Admin.Prefix
		admin.Extra = func(mux *http.ServeMux) {
			mux.HandleFunc("POST "+prefix+"/snapshot", func(w http.ResponseWriter, r *http.Request) {
				if node == nil {
					http.Error(w, "recovering", http.StatusServiceUnavailable)
					return
				}
				s, err := node.Snapshot(true)
				if errors.Is(err, replica.ErrSnapshotBusy) {
					http.Error(w, "a snapshot is already in progress", http.StatusConflict)
					return
				}
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				json.NewEncoder(w).Encode(map[string]any{"snapshot_index": s})
			})
			// The cluster endpoints exist once recovery has created the node.
			later := func(w http.ResponseWriter, r *http.Request) {
				if m := clusterMux.Load(); m != nil {
					m.ServeHTTP(w, r)
					return
				}
				w.Header().Set("Retry-After", "1")
				http.Error(w, "recovering", http.StatusServiceUnavailable)
			}
			for _, pat := range []string{"GET " + prefix + "/cluster", "POST " + prefix + "/members",
				"DELETE " + prefix + "/members/{node}", "POST " + prefix + "/leader/transfer"} {
				mux.HandleFunc(pat, later)
			}
		}
		admin.StatsExtra = func(m map[string]any) {
			if node != nil {
				m["wal_bytes"] = node.LogBytes()
				m["snapshot_index"] = node.SnapshotIndex()
			} else {
				m["wal_bytes"], m["snapshot_index"] = 0, 0
			}
		}
		metrics.SetCluster(vp.Params.Observability.LabelPeer, func() server.ClusterGauges {
			if node == nil {
				return server.ClusterGauges{}
			}
			st := node.Status()
			g := server.ClusterGauges{IsLeader: st.Role == raft.RoleLeader, LeaderChanges: node.LeaderChanges()}
			if g.IsLeader {
				g.Lag = node.Lag()
			}
			return g
		})
	}
	if vp.Depth == 3 {
		admin.Extra = func(mux *http.ServeMux) {
			mux.HandleFunc("POST "+vp.Params.Admin.Prefix+"/snapshot", func(w http.ResponseWriter, r *http.Request) {
				store := recovered.Load()
				if store == nil {
					http.Error(w, "recovering", http.StatusServiceUnavailable)
					return
				}
				s, err := store.Snapshot()
				if errors.Is(err, persist.ErrBusy) {
					http.Error(w, "a snapshot is already in progress", http.StatusConflict)
					return
				}
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				json.NewEncoder(w).Encode(map[string]any{"snapshot_index": s})
			})
		}
		admin.StatsExtra = func(m map[string]any) {
			if store := recovered.Load(); store != nil {
				m["wal_bytes"] = store.WAL.WALBytes()
				m["snapshot_index"] = store.SnapshotIndex()
			} else {
				m["wal_bytes"], m["snapshot_index"] = 0, 0
			}
		}
	}

	// SIGTERM ends the process with exit code 0 at any time (REQ-F1-OPS-001). During the recovery nobody has been served
	// yet, and what is on disk is good at every moment (REQ-F1-REC-005), so there is nothing to finish.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	recoveryOver := make(chan struct{})
	go func() {
		select {
		case <-sig:
			log.Info("SIGTERM received during the recovery, exiting")
			os.Exit(0)
		case <-recoveryOver:
		}
	}()

	// Admin first: readiness answers 503 until recovery has finished and the
	// KVP port accepts connections (REQ-F1-REC-003).
	adminLn, err := net.Listen("tcp", *adminAddr)
	if err != nil {
		fail(log, "admin listen", err)
	}
	go func() {
		if err := admin.Serve(adminLn); err != nil {
			fail(log, "admin serve", err)
		}
	}()

	if vp.Depth == 3 {
		t0 := time.Now()
		store, err := persist.Open(*dataDir, *syncMode != "batch", eng, persist.Hooks{
			ObserveFsync:   metrics.ObserveFsync,
			SnapshotDone:   metrics.SnapshotDone,
			SnapshotFailed: func(err error) { log.Event("warn", "snapshot_failed", err.Error()) },
			Fatal: func(event string, err error) {
				log.Event("error", event, err.Error())
				os.Exit(4)
			},
		})
		var ce *persist.CorruptionError
		if errors.As(err, &ce) {
			log.Event("error", "corruption_detected", ce.Why, "file", ce.File, "offset", ce.Offset)
			os.Exit(3)
		}
		if err != nil {
			fail(log, "recovery", err)
		}
		eng.SetLog(store.Append)
		recovered.Store(store)
		log.Info("recovered", "seconds", time.Since(t0).Seconds(), "snapshot_index", store.SnapshotIndex(),
			"last_lsn", store.WAL.LastLSN())
	}
	if vp.Depth >= 4 {
		t0 := time.Now()
		n, err := openReplica(log, eng, metrics, *nodeName, *kvAddrs, *adminAddrs, *peerAddrs, *members, *dataDir,
			*syncMode != "batch")
		var ce *raftlog.CorruptionError
		if errors.As(err, &ce) {
			log.Event("error", "corruption_detected", ce.Why, "file", ce.File, "offset", ce.Offset)
			os.Exit(3)
		}
		if err != nil {
			fail(log, "recovery", err)
		}
		if err := n.Start(); err != nil {
			fail(log, "peer listen", err)
		}
		node = n
		m := http.NewServeMux()
		node.RegisterAdmin(m, vp.Params.Admin.Prefix)
		clusterMux.Store(m)
		log.Info("recovered", "seconds", time.Since(t0).Seconds(), "applied_index", node.Applied())
	} else {
		eng.Start() // replicated tasks expire keys at the times the log assigns, not in the background
	}

	recoveryOver <- struct{}{} // not closed: once this returns, only the main goroutine takes the signal
	if err := srv.Listen(*kvAddr); err != nil {
		fail(log, "kv listen", err)
	}
	go srv.Serve()
	log.Info("serving", "kv", *kvAddr, "admin", *adminAddr, "capacity_bytes", *capacity, "sync", *syncMode)

	<-sig
	log.Info("SIGTERM received, draining")
	if node != nil {
		node.Handoff(500 * time.Millisecond)
	}
	srv.Shutdown(4 * time.Second)
	if store := recovered.Load(); store != nil {
		store.Close()
	}
	if node != nil {
		node.Stop()
	}
	log.Info("exiting")
	os.Exit(0)
}

// memoryHeadroom is what the Go runtime may use on top of the capacity. REQ-F1-RES-002 allows the process 512 MiB
// and 16 MiB per open connection. The data stays when connections close, so the limit does not count on the second
// part, and it leaves 64 MiB of the first for memory outside the runtime and for a collector that is a little late.
// A replicated task also holds log entries that the other members do not have yet, and values that a snapshot still
// reads.
func memoryHeadroom(depth int) int64 {
	if depth < 4 {
		return 448 << 20
	}
	return 1 << 30
}

// cluster gives the server the replica once recovery has created it, before
// the KVP port opens.
type cluster struct{ node **replica.Node }

func (c cluster) Leading() (bool, string)                      { return (*c.node).Leading() }
func (c cluster) Read(done func(replica.Outcome))              { (*c.node).Read(done) }
func (c cluster) Write(cmd []byte, done func(replica.Outcome)) { (*c.node).Write(cmd, done) }

// openReplica recovers this node of a replicated deployment.
func openReplica(log *server.Logger, eng *engine.Engine, metrics *server.Metrics, self, kvAddrs, adminAddrs,
	peerAddrs, members, dataDir string, alwaysSync bool) (*replica.Node, error) {
	kv, err := parseAddrs(kvAddrs)
	if err != nil {
		return nil, fmt.Errorf("--kv-addrs: %w", err)
	}
	adm, err := parseAddrs(adminAddrs)
	if err != nil {
		return nil, fmt.Errorf("--admin-addrs: %w", err)
	}
	peer, err := parseAddrs(peerAddrs)
	if err != nil {
		return nil, fmt.Errorf("--peer-addrs: %w", err)
	}
	var nodes []replica.NodeInfo
	for _, a := range kv {
		nodes = append(nodes, replica.NodeInfo{Name: a[0], KV: a[1], Admin: lookup(adm, a[0]), Peer: lookup(peer, a[0])})
	}
	return replica.Open(replica.Config{
		Self: self, Nodes: nodes, Members: strings.Split(members, ","), DataDir: dataDir, Sync: alwaysSync,
		Engine: eng, Log: log,
		Hooks: replica.Hooks{
			ObserveFsync: metrics.ObserveFsync,
			SnapshotDone: metrics.SnapshotDone,
			Fatal: func(event string, err error) {
				log.Event("error", event, err.Error())
				os.Exit(4)
			},
		},
	})
}

// parseAddrs parses name=host:port,... in order.
func parseAddrs(s string) ([][2]string, error) {
	var out [][2]string
	for _, part := range strings.Split(s, ",") {
		name, addr, ok := strings.Cut(part, "=")
		if !ok || name == "" || addr == "" {
			return nil, fmt.Errorf("bad entry %q", part)
		}
		out = append(out, [2]string{name, addr})
	}
	return out, nil
}

func lookup(addrs [][2]string, name string) string {
	for _, a := range addrs {
		if a[0] == name {
			return a[1]
		}
	}
	return ""
}

func fail(log *server.Logger, what string, err error) {
	log.Error(fmt.Sprintf("%s: %v", what, err))
	os.Exit(1)
}
