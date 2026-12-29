// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package service

import (
    "bytes"
    "context"
    "crypto/rand"
    "encoding/hex"
    "encoding/json"
    "errors"
    "fmt"
    "io"
    "net/http"
    "os"
    "sort"
    "strconv"
    "strings"
    "time"
    "infracraftbench.local/harborstone/internal/device"
)

type clusterView struct {
    Cluster string `json:"cluster_id"`
    Ready bool `json:"ready"`
    Nodes []NodeState `json:"nodes"`
    Routes []Route `json:"routes"`
}

func (s *Server) control() Node {
    for _, n := range s.Config.Nodes { if n.Role=="control" { return n } }
    return Node{}
}

func (s *Server) initialView() clusterView {
    v:=clusterView{Cluster:s.Config.ClusterID, Routes:s.defaultRoutes()}
    for _,n:=range s.dataNodes() { v.Nodes=append(v.Nodes,NodeState{ID:n.ID,Health:"ok",Reachable:true,Leaders:[]int{}}) }
    v.assign(nil)
    return v
}

func (v *clusterView) assign(previous []Route) {
    available := map[string]bool{}
    for _, node := range v.Nodes {
        available[node.ID] = node.Reachable && node.Health != "isolated"
    }
    for i:=range v.Routes {
        r:=&v.Routes[i]
        // Keep a healthy incumbent across member rejoin. A restarted replica
        // can acquire durable copies without taking the foreground read load.
        if len(previous)==len(v.Routes) && available[previous[i].Leader] {
            r.Leader = previous[i].Leader
        } else {
            for _, replica := range r.Replicas {
                if available[replica] { r.Leader = replica; break }
            }
        }
        if len(previous)==len(v.Routes) {
            epoch,_:=strconv.ParseUint(previous[i].Epoch,10,64)
            if previous[i].Leader!=r.Leader { epoch++ }
            r.Epoch=strconv.FormatUint(epoch,10)
        }
    }
    for i:=range v.Nodes {
        v.Nodes[i].Leaders=[]int{}
        for _,r:=range v.Routes { if r.Leader==v.Nodes[i].ID { v.Nodes[i].Leaders=append(v.Nodes[i].Leaders,r.Shard) } }
    }
}

func (s *Server) routes() []Route {
    s.routesMu.RLock(); defer s.routesMu.RUnlock()
    if s.view.Routes==nil { return s.defaultRoutes() }
    return s.view.Routes
}

func (s *Server) currentView(ctx context.Context) (clusterView,error) {
    s.routesMu.RLock()
    v,updated:=s.view,s.updated
    s.routesMu.RUnlock()
    if s.Self.ID==s.control().ID || time.Since(updated)<300*time.Millisecond { return v,nil }
    req,err:=http.NewRequestWithContext(ctx,"GET",s.control().URL+"/internal/view",nil)
    if err!=nil { return clusterView{},err }
    res,err:=s.client.Do(req)
    if err!=nil { return clusterView{},err }
    defer res.Body.Close()
    var next clusterView
    if res.StatusCode!=200 || json.NewDecoder(io.LimitReader(res.Body,1<<20)).Decode(&next)!=nil || len(next.Routes)!=ShardCount || len(next.Nodes)!=5 { return clusterView{},errors.New("invalid controller view") }
    s.routesMu.Lock(); s.view=next; s.updated=time.Now(); s.routesMu.Unlock()
    return next,nil
}

func (v clusterView) reachableQuorum() bool {
    reachable := map[string]bool{}
    for _, node := range v.Nodes { reachable[node.ID] = node.Reachable }
    for _, route := range v.Routes {
        count := 0
        for _, replica := range route.Replicas {
            if reachable[replica] { count++ }
        }
        if count < 2 { return false }
    }
    return len(v.Routes) == ShardCount
}

func (s *Server) ready(ctx context.Context) bool {
    if s.Self.Role == "data" { return s.DB != nil }
    ctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
    defer cancel()
    view, err := s.currentView(ctx)
    return err == nil && view.Ready
}

func (s *Server) serveView(w http.ResponseWriter,r *http.Request) {
    v,err:=s.currentView(r.Context())
    if err!=nil { reply(w,503,fail("UNAVAILABLE",true,true)); return }
    switch r.URL.Path {
    case "/internal/view": reply(w,200,v)
    case "/admin/v1/nodes": reply(w,200,map[string]any{"cluster_id":v.Cluster,"nodes":v.Nodes})
    case "/admin/v1/routes": reply(w,200,v.Routes)
    }
}

func (s *Server) serveDevice(w http.ResponseWriter,r *http.Request) { reply(w,200,s.device.Snapshot()) }

func p99(old,now device.Sample) float64 {
    if now.Count<=old.Count { return 0 }
    threshold:=(99*(now.Count-old.Count)+99)/100
    var cumulative uint64
    for i,current:=range now.Detail {
        if current<old.Detail[i] { return 0 }
        cumulative+=current-old.Detail[i]
        if cumulative>=threshold { return float64(uint64(1000)<<i)/1e9 }
    }
    return 0
}

type probeResult struct { node string; sample [3]device.Sample; live bool }
func (s *Server) samples(ctx context.Context) map[string]probeResult {
    replies:=make(chan probeResult,5)
    nodes:=s.dataNodes()
    for _,node:=range nodes {
        go func(n Node) {
            p:=probeResult{node:n.ID}
            req,err:=http.NewRequestWithContext(ctx,"GET",n.URL+"/internal/device",nil)
            if err==nil {
                res,err:=s.client.Do(req)
                if err==nil {
                    p.live=res.StatusCode==200 && json.NewDecoder(io.LimitReader(res.Body,32768)).Decode(&p.sample)==nil
                    res.Body.Close()
                }
            }
            replies<-p
        }(node)
    }
    out:=map[string]probeResult{}
    for range nodes { p:=<-replies; out[p.node]=p }
    return out
}

func detectorWindow() time.Duration {
    if value:=os.Getenv("S1_DETECTOR_WINDOW"); value!="" {
        if result,err:=time.ParseDuration(value); err==nil && result>=time.Second && result<=5*time.Second { return result }
    }
    return 5*time.Second
}

func (s *Server) observe(ctx context.Context) {
    window:=detectorWindow()
    ticker:=time.NewTicker(window); defer ticker.Stop()
    prev:=map[string]probeResult{}
    streak:=map[string]int{}
    isolated:=""
    var lastSlow time.Time
    for {
        select { case <-ctx.Done():return; case <-ticker.C: }
        sampleCtx,cancel:=context.WithTimeout(ctx,750*time.Millisecond)
        current:=s.samples(sampleCtx); cancel()
        v:=s.initialView()
        quantiles:=map[string]float64{}
        var positive []float64
        for i:=range v.Nodes {
            n:=&v.Nodes[i]; p:=current[n.ID]; n.Reachable=p.live
            if !p.live || !prev[n.ID].live { continue }
            q:=p99(prev[n.ID].sample[2],p.sample[2])
            if q>0 { quantiles[n.ID]=q; positive=append(positive,q) }
        }
        sort.Float64s(positive)
        now:=time.Now()
        if len(positive)>=3 {
            median:=positive[len(positive)/2]
            largest:=""
            for _,n:=range v.Nodes {
                q:=quantiles[n.ID]
                if q>10*median && q>=.02 {
                    streak[n.ID]++
                    if q>quantiles[largest] { largest=n.ID }
                    if n.ID==isolated { lastSlow=now }
                } else { streak[n.ID]=0 }
            }
            if isolated=="" && largest!="" && streak[largest]>=3 {
                isolated=largest; lastSlow=now
                s.alert(ctx,isolated,"firing",quantiles[isolated])
            } else if isolated!="" && current[isolated].live && quantiles[isolated]>0 && now.Sub(lastSlow)>=13*window {
                s.alert(ctx,isolated,"resolved",quantiles[isolated]); isolated=""
            }
        }
        for i:=range v.Nodes { if v.Nodes[i].ID==isolated { v.Nodes[i].Health="isolated" } }
        v.Ready=v.reachableQuorum()
        s.routesMu.Lock(); v.assign(s.view.Routes); s.view=v; s.updated=now; s.routesMu.Unlock()
        prev=current
    }
}

func (s *Server) alert(ctx context.Context,node,state string,quantile float64) {
    if s.Config.AlertURL=="" { return }
    identity:=make([]byte,16); if _,err:=rand.Read(identity); err!=nil { return }
    body,_:=json.Marshal(map[string]any{"schema":"s1-alert-v1","event_id":hex.EncodeToString(identity),
        "cluster_id":s.Config.ClusterID,"node":node,"device":s.node(node).Device,"event":"node_slow",
        "state":state,"reason":"disk_latency","observed_p99_seconds":quantile})
    s.background(ctx,func(ctx context.Context) {
        for ctx.Err()==nil {
            req,err:=http.NewRequestWithContext(ctx,"POST",s.Config.AlertURL,bytes.NewReader(body)); if err!=nil { return }
            req.Header.Set("Content-Type","application/json")
            res,err:=s.client.Do(req)
            if err==nil { io.Copy(io.Discard,res.Body); res.Body.Close(); if res.StatusCode/100==2 { return } }
            select { case <-ctx.Done():return; case <-time.After(time.Second): }
        }
    })
}

func (s *Server) metrics(w http.ResponseWriter,_ *http.Request) {
    w.Header().Set("Content-Type","text/plain; version=0.0.4")
    fmt.Fprintf(w,"harborstone_up{node=%q,role=%q} 1\n",s.Self.ID,s.Self.Role)
    if s.device==nil { return }
    var out strings.Builder
    fmt.Fprintf(&out,"s1_backend_reads_total{node=%q} %d\n",s.Self.ID,s.backendReads.Load())
    for direction,n:=range map[string]uint64{"sent":s.repairSent.Load(),"received":s.repairReceived.Load()} {
        fmt.Fprintf(&out,"s1_repair_bytes_total{node=%q,direction=%q} %d\n",s.Self.ID,direction,n)
    }
    snapshot:=s.device.Snapshot()
    for i,op:=range []string{"read","write","fsync"} {
        sample:=snapshot[i]
        labels:=fmt.Sprintf("node=%q,device=%q,op=%q",s.Self.ID,s.Self.Device,op)
        for j,edge:=range []string{"0.001","0.005","0.01","0.05","0.1","0.5","1","5"} {
            fmt.Fprintf(&out,"s1_disk_latency_seconds_bucket{%s,le=%q} %d\n",labels,edge,sample.Buckets[j])
        }
        fmt.Fprintf(&out,"s1_disk_latency_seconds_bucket{%s,le=\"+Inf\"} %d\n",labels,sample.Count)
        fmt.Fprintf(&out,"s1_disk_latency_seconds_count{%s} %d\n",labels,sample.Count)
        fmt.Fprintf(&out,"s1_disk_latency_seconds_sum{%s} %.9f\n",labels,float64(sample.NS)/1e9)
    }
    io.WriteString(w,out.String())
}
