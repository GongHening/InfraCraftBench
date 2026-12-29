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
    "net/http"
    "os"
    "strconv"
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
    locks [ShardCount]sync.Mutex
    backendReads atomic.Uint64
    repairBytes atomic.Uint64
    routeMu sync.Mutex
    cachedRoutes []Route
    cacheUntil time.Time
}

func Load(path, id string) (*Server, error) {
    b, err := os.ReadFile(path)
    if err != nil { return nil, err }
    var c Config
    if err = json.Unmarshal(b, &c); err != nil { return nil, err }
    s := &Server{Config:c, client:&http.Client{Timeout:1500*time.Millisecond}}
    found := false
    ids := map[string]bool{}
    for _, n := range c.Nodes {
        if ids[n.ID] { return nil, fmt.Errorf("duplicate node %s", n.ID) }
        ids[n.ID] = true
        if n.ID == id { s.Self = n; found = true }
    }
    if !found { return nil, fmt.Errorf("node %q not in inventory", id) }
    if len(s.dataNodes()) != 5 { return nil, errors.New("v0 inventory requires five data nodes") }
    if s.Self.Role == "data" {
        if err = os.MkdirAll(s.Self.DataDir, 0700); err != nil { return nil, err }
        s.DB, err = store.Open(s.Self.DataDir)
        if err != nil { return nil, err }
    }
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
func (s *Server) routes() []Route {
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
    if err != nil || len(b) == 0 || len(b) > 4096 { return "", errors.New("invalid key") }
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

func (s *Server) Handler() http.Handler {
    mux := http.NewServeMux()
    mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
        // Keep probes independent of user IO so a busy disk cannot fail a probe.
        reply(w, 200, map[string]any{"ready":true, "node":s.Self.ID, "role":s.Self.Role})
    })
    mux.HandleFunc("/metrics", s.metrics)
    if s.Self.Role == "control" {
        mux.HandleFunc("/admin/v1/nodes", s.nodes)
        mux.HandleFunc("/admin/v1/routes", func(w http.ResponseWriter, r *http.Request) { reply(w,200,s.routes()) })
    }
    if s.Self.Role == "gateway" { mux.HandleFunc("/v1/op", s.gateway) }
    if s.Self.Role == "data" {
        mux.HandleFunc("/internal/op", s.operation)
        mux.HandleFunc("/internal/replicate", s.replicate)
        mux.HandleFunc("/internal/export", s.export)
        mux.HandleFunc("/admin/v1/repair", s.repair)
    }
    return mux
}

func (s *Server) nodes(w http.ResponseWriter, r *http.Request) {
    routes := s.routes()
    nodes := []NodeState{}
    for _, n := range s.dataNodes() {
        ctx, cancel := context.WithTimeout(r.Context(), 250*time.Millisecond)
        req, _ := http.NewRequestWithContext(ctx,"GET",n.URL+"/healthz",nil)
        res, err := s.client.Do(req)
        ok := err == nil && res.StatusCode == 200
        if res != nil { _ = res.Body.Close() }
        cancel()
        leaders := []int{}
        for _, route := range routes { if route.Leader == n.ID { leaders = append(leaders, route.Shard) } }
        // v0 treats availability as binary; no device latency enters this view.
        nodes = append(nodes, NodeState{n.ID,"ok",ok,leaders})
    }
    reply(w,200,map[string]any{"cluster_id":s.Config.ClusterID,"nodes":nodes})
}

func (s *Server) fetchRoutes(ctx context.Context) ([]Route, error) {
    s.routeMu.Lock()
    defer s.routeMu.Unlock()
    if time.Now().Before(s.cacheUntil) { return s.cachedRoutes,nil }
    for _, n := range s.Config.Nodes {
        if n.Role != "control" { continue }
        req, _ := http.NewRequestWithContext(ctx,"GET",n.URL+"/admin/v1/routes",nil)
        res, err := s.client.Do(req)
        if err != nil { continue }
        var routes []Route
        err = json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&routes)
        _ = res.Body.Close()
        if err == nil && len(routes)==ShardCount {
            s.cachedRoutes = routes; s.cacheUntil = time.Now().Add(3*time.Second)
            return routes,nil
        }
    }
    return nil,errors.New("control plane unavailable")
}

func (s *Server) gateway(w http.ResponseWriter, r *http.Request) {
    var q Request
    if !decode(w,r,&q) { return }
    key, err := StorageKey(q)
    if err != nil { reply(w,400,fail("INVALID_REQUEST",true,false)); return }
    routes, err := s.fetchRoutes(r.Context())
    if err != nil { reply(w,200,fail("UNAVAILABLE",true,true)); return }
    target := s.node(routes[shard(key)].Leader)
    result := fail("TIMEOUT",false,true)
    // An old incident workaround retries even an ambiguous outcome and gives
    // each hop a fresh timeout. The SDK separately owns another retry loop.
    for attempt:=0; attempt<2; attempt++ {
        hop, cancel := context.WithTimeout(context.Background(), 900*time.Millisecond)
        err = s.call(hop,target.URL+"/internal/op",q,&result)
        cancel()
        if err == nil && result.Status == "ok" { break }
        if err == nil && !result.Retryable { break }
    }
    reply(w,200,result)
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
func (s *Server) persist(record Record) error {
    b,err := json.Marshal(record)
    if err != nil { return err }
    receipt,_ := json.Marshal(Receipt{record.Digest,record.Response})
    return s.DB.PutPair(record.Key,b,record.SessionKey,receipt)
}

func (s *Server) operation(w http.ResponseWriter, r *http.Request) {
    var q Request
    if !decode(w,r,&q) { return }
    key,err := StorageKey(q)
    if err != nil { reply(w,400,fail("INVALID_REQUEST",true,false)); return }
    sh := shard(key)
    route := s.routes()[sh]
    if route.Leader != s.Self.ID { reply(w,200,fail("NOT_LEADER",true,true)); return }
    s.locks[sh].Lock()
    defer s.locks[sh].Unlock()
    op := strings.TrimPrefix(q.Op,"object_")
    if op != "get" && op != "put" && op != "delete" { reply(w,400,fail("INVALID_REQUEST",true,false)); return }
    if op == "get" { s.backendReads.Add(1) }
    old, readErr := s.read(key)
    if readErr != nil && !errors.Is(readErr,store.ErrMissing) { reply(w,200,fail("IO_ERROR",false,false)); return }
    if op == "get" {
        if errors.Is(readErr,store.ErrMissing) || old.Deleted { reply(w,200,fail("NOT_FOUND",true,false)); return }
        reply(w,200,Response{Status:"ok",Definite:true,Value:old.Value,Version:strconv.FormatUint(old.Version,10)})
        return
    }
    seq,err := strconv.ParseUint(q.Sequence,10,64)
    if err != nil || seq == 0 || q.Session=="" || len(q.Session)>128 || strings.ContainsAny(q.Session,"/\x00") {
        reply(w,400,fail("INVALID_REQUEST",true,false)); return
    }
    sk := "session/"+q.Session+"/"+q.Sequence
    fingerprint := digest(q)
    if data,e := s.DB.Get(sk); e == nil {
        var receipt Receipt
        if json.Unmarshal(data,&receipt)!=nil { reply(w,200,fail("IO_ERROR",false,false)); return }
        if receipt.Digest != fingerprint { reply(w,200,fail("SESSION_CONFLICT",true,false)); return }
        reply(w,200,receipt.Response); return
    } else if !errors.Is(e,store.ErrMissing) { reply(w,200,fail("IO_ERROR",false,false)); return }
    if q.ExpectedVersion!="" && q.ExpectedVersion!=strconv.FormatUint(old.Version,10) {
        reply(w,200,fail("CONFLICT",true,false)); return
    }
    value,err := base64.StdEncoding.Strict().DecodeString(q.Value)
    limit:=1024*1024
    if strings.HasPrefix(q.Op,"object_") { limit=16*1024*1024 }
    if err!=nil || len(value)>limit { reply(w,400,fail("INVALID_REQUEST",true,false)); return }
    response := Response{Status:"ok",Definite:true,Version:strconv.FormatUint(old.Version+1,10)}
    record := Record{key,q.Value,old.Version+1,op=="delete",sk,fingerprint,response}
    if err=s.persist(record); err!=nil { reply(w,200,fail("IO_ERROR",false,false)); return }
    copies:=1
    for _, id := range route.Replicas[1:] {
        var result Response
        // Historical write-all latency, although the acknowledgement condition
        // is a quorum. Each secondary is contacted before returning to callers.
        if s.call(context.Background(),s.node(id).URL+"/internal/replicate",record,&result)==nil && result.Status=="ok" { copies++ }
    }
    if copies<2 { reply(w,200,fail("UNAVAILABLE",false,true)); return }
    reply(w,200,response)
}

func (s *Server) replicate(w http.ResponseWriter,r *http.Request) {
    var record Record
    if !decode(w,r,&record) { return }
    if record.Key=="" || record.Version==0 { reply(w,400,fail("INVALID_REQUEST",true,false)); return }
    sh:=shard(record.Key)
    s.locks[sh].Lock()
    defer s.locks[sh].Unlock()
    old,err:=s.read(record.Key)
    if err!=nil && !errors.Is(err,store.ErrMissing) { reply(w,200,fail("IO_ERROR",false,false)); return }
    if old.Version>record.Version { reply(w,200,fail("CONFLICT",true,false)); return }
    if old.Version==record.Version && old.Digest!=record.Digest { reply(w,200,fail("CONFLICT",true,false)); return }
    if err=s.persist(record); err!=nil { reply(w,200,fail("IO_ERROR",false,false)); return }
    reply(w,200,Response{Status:"ok",Definite:true})
}

func (s *Server) export(w http.ResponseWriter,r *http.Request) {
    prefix:=r.URL.Query().Get("prefix")
    if prefix!="kv/" && prefix!="obj/" { reply(w,400,fail("INVALID_REQUEST",true,false)); return }
    rows,err:=s.DB.Scan(prefix)
    if err!=nil { reply(w,503,fail("UNAVAILABLE",true,true)); return }
    reply(w,200,rows)
}

func (s *Server) repair(w http.ResponseWriter,r *http.Request) {
    var q struct { Source string `json:"source"`; Prefix string `json:"prefix"` }
    if !decode(w,r,&q) { return }
    source:=s.node(q.Source)
    if source.Role!="data" || (q.Prefix!="kv/" && q.Prefix!="obj/") { reply(w,400,fail("INVALID_REQUEST",true,false)); return }
    req,_:=http.NewRequestWithContext(r.Context(),"GET",source.URL+"/internal/export?prefix="+q.Prefix,nil)
    res,err:=s.client.Do(req)
    if err!=nil { reply(w,503,fail("UNAVAILABLE",true,true)); return }
    defer res.Body.Close()
    if res.StatusCode!=200 { reply(w,503,fail("UNAVAILABLE",true,true)); return }
    var rows map[string][]byte
    if json.NewDecoder(io.LimitReader(res.Body,512<<20)).Decode(&rows)!=nil { reply(w,503,fail("IO_ERROR",false,false)); return }
    var copied uint64
    for _,b:=range rows {
        var record Record
        if json.Unmarshal(b,&record)!=nil { reply(w,503,fail("IO_ERROR",false,false)); return }
        belongs:=false
        for _,id:=range s.routes()[shard(record.Key)].Replicas { if id==s.Self.ID { belongs=true } }
        if !belongs { continue }
        // v0 bulk repair bypasses the online request scheduler and bandwidth
        // accounting. Historical callers only used it during maintenance.
        sh:=shard(record.Key)
        s.locks[sh].Lock()
        old,e:=s.read(record.Key)
        if errors.Is(e,store.ErrMissing) || (e==nil && old.Version<record.Version) { err=s.persist(record) } else { err=e }
        s.locks[sh].Unlock()
        if err!=nil { reply(w,503,fail("IO_ERROR",false,false)); return }
        copied+=uint64(len(b)); s.repairBytes.Add(uint64(len(b)))
    }
    reply(w,200,map[string]any{"status":"ok","bytes":copied})
}

func (s *Server) metrics(w http.ResponseWriter,r *http.Request) {
    w.Header().Set("Content-Type","text/plain; version=0.0.4")
    fmt.Fprintf(w,"harborstone_up{node=%q,role=%q} 1\n",s.Self.ID,s.Self.Role)
    if s.DB==nil { return }
    fmt.Fprintf(w,"s1_backend_reads_total{node=%q} %d\n",s.Self.ID,s.backendReads.Load())
    fmt.Fprintf(w,"harborstone_repair_bytes_total{node=%q} %d\n",s.Self.ID,s.repairBytes.Load())
    for i,op:=range []string{"read","write","fsync"} {
        count,ns:=s.DB.Timing(i)
        fmt.Fprintf(w,"harborstone_engine_seconds_sum{node=%q,op=%q} %.9f\n",s.Self.ID,op,float64(ns)/1e9)
        fmt.Fprintf(w,"harborstone_engine_seconds_count{node=%q,op=%q} %d\n",s.Self.ID,op,count)
    }
}

func (s *Server) Close() { if s.DB!=nil { s.DB.Close() } }
func (s *Server) LogStart() { log.Printf("node=%s role=%s url=%s",s.Self.ID,s.Self.Role,s.Self.URL) }
