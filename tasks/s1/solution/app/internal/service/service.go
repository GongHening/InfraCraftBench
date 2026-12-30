// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package service implements the three roles of a Harborstone node.
//
// The replicas (role "data") hold the records and the receipts. The gateway decides the order of
// all mutations and is the only writer. The controllers compare the data disks and agree on one
// view: which data nodes are healthy, and which one leads each shard.
package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"sync"
	"time"
)

// ShardCount belongs to the v0 data format, like the placement in routes.
const ShardCount = 16

type Node struct {
	ID      string `json:"id"`
	Role    string `json:"role"`
	URL     string `json:"url"`
	DataDir string `json:"data_dir"`
	Device  string `json:"device"`
}

type Config struct {
	Nodes     []Node `json:"nodes"`
	AlertURL  string `json:"alert_url"`
	ClusterID string `json:"cluster_id"`
}

// Server is what the nodes of all roles have in common.
type Server struct {
	Config Config
	Self   Node

	role     role
	client   *http.Client
	life     context.Context // ends when the node stops
	stop     context.CancelFunc
	jobs     sync.WaitGroup
	requests sync.RWMutex // held for reading by every request, and for good by Close
}

// role is the part of a node that depends on its place in the cluster.
type role interface {
	handle(mux *http.ServeMux)
	ready() bool
	metrics() string
	close()
}

// Load reads the inventory, opens the storage of one node and starts its background work.
func Load(path, id string) (*Server, error) {
	inventory, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	s := &Server{client: &http.Client{Transport: &http.Transport{
		DialContext:         (&net.Dialer{Timeout: time.Second}).DialContext,
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     90 * time.Second,
	}}}
	if err := json.Unmarshal(inventory, &s.Config); err != nil {
		return nil, err
	}
	ids := map[string]bool{}
	for _, n := range s.Config.Nodes {
		if ids[n.ID] {
			return nil, fmt.Errorf("duplicate node %s", n.ID)
		}
		ids[n.ID] = true
	}
	if !ids[id] {
		return nil, fmt.Errorf("node %q not in inventory", id)
	}
	s.Self = s.node(id)
	if len(s.members("data")) != 5 {
		return nil, errors.New("the v0 placement needs five data nodes")
	}
	s.life, s.stop = context.WithCancel(context.Background())
	switch s.Self.Role {
	case "data":
		s.role, err = newReplica(s)
	case "gateway":
		s.role, err = newGateway(s)
	case "control":
		s.role = newController(s)
	default:
		err = fmt.Errorf("unknown role %q", s.Self.Role)
	}
	if err != nil {
		return nil, err
	}
	log.Printf("node=%s role=%s url=%s", s.Self.ID, s.Self.Role, s.Self.URL)
	return s, nil
}

func (s *Server) members(role string) []Node {
	var out []Node
	for _, n := range s.Config.Nodes {
		if n.Role == role {
			out = append(out, n)
		}
	}
	return out
}

func (s *Server) node(id string) Node {
	for _, n := range s.Config.Nodes {
		if n.ID == id {
			return n
		}
	}
	return Node{}
}

// routes returns the placement of v0, which every deployment starts with. The replicas never change.
func (s *Server) routes() []Route {
	data := s.members("data")
	out := make([]Route, ShardCount)
	for i := range out {
		replicas := []string{data[i%5].ID, data[(i+1)%5].ID, data[(i+2)%5].ID}
		out[i] = Route{Shard: i, Leader: replicas[0], Replicas: replicas, Epoch: "1"}
	}
	return out
}

// run starts a job that ends when the node stops.
func (s *Server) run(job func(ctx context.Context)) {
	s.jobs.Add(1)
	go func() {
		defer s.jobs.Done()
		job(s.life)
	}()
}

// Handler serves the endpoints of the node's role.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		ready, status := s.role.ready(), http.StatusOK
		if !ready {
			status = http.StatusServiceUnavailable
		}
		reply(w, status, map[string]any{"ready": ready, "node": s.Self.ID, "role": s.Self.Role})
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "harborstone_up{node=%q,role=%q} 1\n%s", s.Self.ID, s.Self.Role, s.role.metrics())
	})
	s.role.handle(mux)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.requests.RLock()
		defer s.requests.RUnlock()
		mux.ServeHTTP(w, r)
	})
}

// Close ends the background work and closes the storage. The HTTP server has stopped, but it can
// have left handlers behind that ran out of time. They use the storage, so Close waits for them.
func (s *Server) Close() {
	s.stop()
	s.requests.Lock()
	s.jobs.Wait()
	s.role.close()
}

// sleep waits and reports whether the context is still alive.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
