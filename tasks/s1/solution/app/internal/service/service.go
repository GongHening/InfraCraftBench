// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package service is the v0 control, gateway, and data-node implementation.
package service

import (
    "bytes"
    "context"
    "crypto/sha256"
    "encoding/base64"
    "encoding/hex"
    "encoding/json"
    "errors"
    "fmt"
    "hash/fnv"
    "io"
    "log"
    "infracraftbench.local/harborstone/internal/device"
    "net/http"
    "os"
    "strings"
    "sync"
    "sync/atomic"
    "time"

    "infracraftbench.local/harborstone/internal/store"
)

const ShardCount = 16

type Node struct {
    ID string `json:"id"`
    Role string `json:"role"`
    URL string `json:"url"`
    DataDir string `json:"data_dir"`
    Device string `json:"device"`
}
type Config struct {
    Nodes []Node `json:"nodes"`
    AlertURL string `json:"alert_url"`
    ClusterID string `json:"cluster_id"`
}
type Request struct {
    Op string `json:"op"`
    Key string `json:"key"`
    Value string `json:"value,omitempty"`
    Session string `json:"session,omitempty"`
    Sequence string `json:"sequence,omitempty"`
    ExpectedVersion string `json:"expected_version,omitempty"`
}
type Response struct {
    Status string `json:"status"`
    Code string `json:"code,omitempty"`
    Definite bool `json:"definite"`
    Retryable bool `json:"retryable"`
    Value string `json:"value,omitempty"`
    Version string `json:"version,omitempty"`
    Attempts int `json:"attempts,omitempty"`
}
type Record struct {
    Key string `json:"key"`
    Value string `json:"value"`
    Version uint64 `json:"version"`
    Deleted bool `json:"deleted"`
    SessionKey string `json:"session_key"`
    Digest string `json:"digest"`
    Response Response `json:"response"`
}
type Receipt struct {
    // Retain placement even when a later mutation replaces the record.
    // Older databases have digest and response only.
    Key string `json:"key,omitempty"`
    Digest string `json:"digest"`
    Response Response `json:"response"`
}
type Route struct {
    Shard int `json:"shard"`
    Leader string `json:"leader"`
    Replicas []string `json:"replicas"`
    Epoch string `json:"epoch"`
}
type NodeState struct {
    ID string `json:"id"`
    Health string `json:"health"`
    Reachable bool `json:"reachable"`
    Leaders []int `json:"leaders"`
}

type Server struct {
    Config Config
    Self Node
    DB *store.DB
    client *http.Client
    locks [256]sync.RWMutex
    sessions [256]sync.Mutex
    backendReads atomic.Uint64
    routesMu sync.RWMutex
    view clusterView
    updated time.Time
    stop context.CancelFunc
    wg sync.WaitGroup
    device *device.Monitor
    repairBudget pace
    repairMu sync.Mutex
    repairSent atomic.Uint64
    repairReceived atomic.Uint64
}
func Load(path, id string) (*Server, error) {
    b, err := os.ReadFile(path)
    if err != nil { return nil, err }
    var c Config
    if err = json.Unmarshal(b, &c); err != nil { return nil, err }
    s := &Server{Config:c, client:&http.Client{Timeout:8*time.Second}}
    found := false
    ids := map[string]bool{}
    for _, n := range c.Nodes {
        if ids[n.ID] { return nil, fmt.Errorf("duplicate node %s", n.ID) }
        ids[n.ID] = true
        if n.ID == id { s.Self = n; found = true }
    }
    if !found { return nil, fmt.Errorf("node %q not in inventory", id) }
    if len(s.dataNodes()) != 5 { return nil, errors.New("v0 inventory requires five data nodes") }
    if s.Self.Role == "data" || s.Self.Role == "gateway" {
        if err = os.MkdirAll(s.Self.DataDir, 0700); err != nil { return nil, err }
        if s.Self.Role == "data" {
            s.device, err = device.Open(s.Self.DataDir)
            if err != nil { return nil, err }
        }
        s.DB, err = store.Open(s.Self.DataDir)
        if err != nil { return nil, err }
    }
    ctx, cancel := context.WithCancel(context.Background())
    s.stop = cancel
    s.view = s.initialView()
    if s.Self.Role == "data" { s.background(ctx, s.device.Probe) }
    if s.Self.ID == s.control().ID { s.background(ctx, s.observe) }
    if s.Self.Role == "gateway" { s.background(ctx, s.deliverBacklog) }
    return s, nil
}

func (s *Server) dataNodes() []Node {
    out := []Node{}
    for _, n := range s.Config.Nodes { if n.Role == "data" { out = append(out, n) } }
    return out
}
func (s *Server) node(id string) Node {
    for _, n := range s.Config.Nodes { if n.ID == id { return n } }
    return Node{}
}
func (s *Server) defaultRoutes() []Route {
    data := s.dataNodes()
    out := make([]Route, ShardCount)
    for sh := range out {
        replicas := []string{data[sh%5].ID, data[(sh+1)%5].ID, data[(sh+2)%5].ID}
        out[sh] = Route{sh, replicas[0], replicas, "1"}
    }
    return out
}
func shard(key string) int {
    h := fnv.New64a(); _, _ = h.Write([]byte(key)); return int(h.Sum64()%ShardCount)
}
func StorageKey(q Request) (string, error) {
    b, err := base64.StdEncoding.Strict().DecodeString(q.Key)
    if err != nil || base64.StdEncoding.EncodeToString(b) != q.Key || len(b) == 0 || len(b) > 4096 { return "", errors.New("invalid key") }
    prefix := "kv/"
    if strings.HasPrefix(q.Op, "object_") { prefix = "obj/" }
    return prefix+hex.EncodeToString(b), nil
}
func fail(code string, definite, retryable bool) Response {
    return Response{Status:"error", Code:code, Definite:definite, Retryable:retryable}
}
func reply(w http.ResponseWriter, status int, v any) {
    w.Header().Set("Content-Type", "application/json")
    w.WriteHeader(status)
    _ = json.NewEncoder(w).Encode(v)
}
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
    if r.Method != "POST" { reply(w, 405, fail("INVALID_REQUEST", true, false)); return false }
    d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 24*1024*1024))
    d.DisallowUnknownFields()
    if err := d.Decode(v); err != nil { reply(w, 400, fail("INVALID_REQUEST", true, false)); return false }
    var extra any
    if err := d.Decode(&extra); err != io.EOF { reply(w, 400, fail("INVALID_REQUEST", true, false)); return false }
    return true
}
func (s *Server) call(ctx context.Context, endpoint string, input any, output any) error {
    b, err := json.Marshal(input)
    if err != nil { return err }
    req, err := http.NewRequestWithContext(ctx, "POST", endpoint, bytes.NewReader(b))
    if err != nil { return err }
    req.Header.Set("Content-Type", "application/json")
    res, err := s.client.Do(req)
    if err != nil { return err }
    defer res.Body.Close()
    if res.StatusCode >= 500 { return fmt.Errorf("peer status %d", res.StatusCode) }
    return json.NewDecoder(io.LimitReader(res.Body, 24*1024*1024)).Decode(output)
}


func (s *Server) background(ctx context.Context, job func(context.Context)) {
    s.wg.Add(1)
    go func(){ defer s.wg.Done(); job(ctx) }()
}

func (s *Server) Handler() http.Handler {
    mux := http.NewServeMux()
    mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
        ready := s.ready(r.Context())
        status := http.StatusOK
        if !ready { status = http.StatusServiceUnavailable }
        reply(w, status, map[string]any{"ready":ready, "node":s.Self.ID, "role":s.Self.Role})
    })
    mux.HandleFunc("/metrics", s.metrics)
    switch s.Self.Role {
    case "control":
        mux.HandleFunc("/internal/view", s.serveView)
        mux.HandleFunc("/admin/v1/nodes", s.serveView)
        mux.HandleFunc("/admin/v1/routes", s.serveView)
    case "gateway":
        mux.HandleFunc("/v1/op", s.gateway)
    case "data":
        mux.HandleFunc("/internal/device", s.serveDevice)
        mux.HandleFunc("/internal/get", s.readReplica)
        mux.HandleFunc("/internal/lookup", s.readReplica)
        mux.HandleFunc("/internal/receipt", s.lookupReceipt)
        mux.HandleFunc("/internal/replicate", s.replicate)
        mux.HandleFunc("/internal/repair/apply", s.replicate)
        mux.HandleFunc("/internal/repair/list", s.listRecords)
        mux.HandleFunc("/internal/repair/fetch", s.fetchRecord)
        mux.HandleFunc("/admin/v1/repair", s.repair)
    }
    return mux
}

func (s *Server) read(key string) (Record,error) {
    var record Record
    b, err := s.DB.Get(key)
    if err != nil { return record,err }
    err = json.Unmarshal(b,&record)
    return record,err
}

func digest(q Request) string {
    b,_ := json.Marshal(q); sum := sha256.Sum256(b); return hex.EncodeToString(sum[:])
}

func (s *Server) Close() {
    if s.stop != nil { s.stop(); s.wg.Wait() }
    if s.device != nil { s.device.Close() }
    if s.DB != nil { s.DB.Close() }
}
func (s *Server) LogStart() { log.Printf("node=%s role=%s url=%s",s.Self.ID,s.Self.Role,s.Self.URL) }
