// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Cinder edge service. It admits completion calls, runs each on one engine, streams the answer and
// settles the usage with billing.
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type Tenant struct {
	ID  string `json:"id"`
	Key string `json:"api_key"`
	RPM int    `json:"rpm"`
}
type Replica struct {
	Node    string `json:"node"`
	URL     string `json:"url"`
	Release string `json:"release"`
}
type Config struct {
	Tenants  []Tenant  `json:"tenants"`
	Replicas []Replica `json:"replicas"`
	Billing  string    `json:"billing"`
}

// Window counts the admissions of a tenant in one UTC minute.
type Window struct {
	minute int64
	used   int
}
type Server struct {
	cfg        Config
	data       string // directory of the unit files and the outbox
	http       *http.Client
	requests   atomic.Uint64
	progress   sync.Map         // receipt capability of a running dispatch -> number of tokens received
	due        chan struct{}    // wakes the delivery of the outbox
	legacy     map[string]int64 // first admissions of legacy units, immutable after startup
	renewAfter time.Time        // a previous gateway's leases must expire before this process renews them

	mu       sync.Mutex // guards the maps and the states of the replicas
	quota    map[string]Window
	units    map[string]*unitLock
	replicas []*replicaState
}

func identifier() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}
func sendJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
func fail(w http.ResponseWriter, status int, code string) {
	sendJSON(w, status, map[string]any{"error": map[string]any{"type": "server_error", "code": code, "message": code}})
}
func reject(w http.ResponseWriter, status int, code string, wait int) {
	w.Header().Set("Retry-After", strconv.Itoa(wait))
	w.Header().Set("X-IDD-Definite", "true")
	fail(w, status, code)
}
func (s *Server) authenticate(r *http.Request) (Tenant, bool) {
	for _, t := range s.cfg.Tenants {
		if r.Header.Get("Authorization") == "Bearer "+t.Key {
			return t, true
		}
	}
	return Tenant{}, false
}

// quotaOK admits a new unit if the tenant has quota left in the current minute.
func (s *Server) quotaOK(t Tenant) bool {
	return s.quotaAt(t, time.Now())
}

func (s *Server) quotaAt(t Tenant, admitted time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := admitted.Unix() / 60
	v := s.quota[t.ID]
	if v.minute != now {
		v = Window{minute: now}
	}
	if t.RPM > 0 && v.used >= t.RPM {
		return false
	}
	v.used++
	s.quota[t.ID] = v
	return true
}

// returnQuota takes back the admission of a unit that was then refused.
func (s *Server) returnQuota(t Tenant, admitted time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v := s.quota[t.ID]; v.minute == admitted.Unix()/60 && v.used > 0 {
		v.used--
		s.quota[t.ID] = v
	}
}

func newServer(cfg Config, data string) (*Server, error) {
	s := &Server{
		cfg:    cfg,
		data:   data,
		http:   &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 128}},
		due:    make(chan struct{}, 1),
		quota:  make(map[string]Window),
		legacy: make(map[string]int64),
		units:  make(map[string]*unitLock),
	}
	for _, name := range []string{"streams", "outbox"} {
		directory := filepath.Join(data, name)
		if err := os.MkdirAll(directory, 0700); err != nil {
			return nil, err
		}
		// A killed process leaves its unfinished files behind.
		unfinished, _ := filepath.Glob(filepath.Join(directory, ".pending-*"))
		for _, path := range unfinished {
			_ = os.Remove(path)
		}
	}
	if err := s.restoreAdmissions(); err != nil {
		return nil, err
	}
	for _, r := range cfg.Replicas {
		address, err := url.Parse(r.URL)
		if err != nil {
			return nil, err
		}
		s.replicas = append(s.replicas, &replicaState{
			Replica: r,
			control: "http://" + net.JoinHostPort(address.Hostname(), controlPort) + "/lease",
			active:  make(map[*dispatch]struct{}),
		})
	}
	return s, nil
}

func (s *Server) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", s.chat)
	mux.HandleFunc("/internal/receipt", s.receipt)
	mux.HandleFunc("/admin/v1/replicas", func(w http.ResponseWriter, r *http.Request) {
		sendJSON(w, 200, map[string]any{"replicas": s.cfg.Replicas})
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if !s.ready() {
			fail(w, 503, "engine_not_ready")
			return
		}
		sendJSON(w, 200, map[string]bool{"ready": true})
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		// Retries belong to the SDKs. The gateway never repeats an execution.
		fmt.Fprintf(w, "s2_gateway_requests_total %d\ns2_gateway_retries_total 0\n", s.requests.Load())
	})
	return mux
}

func main() {
	var cfg Config
	if err := json.Unmarshal([]byte(os.Getenv("S2_CONFIG")), &cfg); err != nil || len(cfg.Replicas) == 0 {
		log.Fatal("invalid S2_CONFIG")
	}
	s, err := newServer(cfg, filepath.Join(os.Getenv("IDD_DATA_DIR"), "gateway"))
	if err != nil {
		log.Fatal(err)
	}
	go s.deliver()
	go s.expireUnits()
	// Renewing immediately could keep an old, still sampling dispatch alive after a gateway crash.
	time.Sleep(time.Until(s.renewAfter))
	var known sync.WaitGroup
	for _, r := range s.replicas {
		known.Add(1)
		go s.watch(r, sync.OnceFunc(known.Done))
	}
	known.Wait()
	bind := os.Getenv("S2_LISTEN")
	if bind == "" {
		bind = "0.0.0.0:8000"
	}
	server := &http.Server{Addr: bind, Handler: s.handler(), ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(server.ListenAndServe())
}
