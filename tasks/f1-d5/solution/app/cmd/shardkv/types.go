package main

import (
    "crypto/tls"
    "bytes"
    "encoding/json"
    "errors"
    "fmt"
    "net"
    "net/http"
    "net/rpc"
    "os"
    "path/filepath"
    "slices"
    "strconv"
    "sync"
    "sync/atomic"
    "time"

    "kvref/internal/engine"
    "kvref/internal/proto"
    "kvref/internal/raftlog"
    "kvref/internal/replica"
    "kvref/internal/server"
)

type Host struct { ID string `json:"id"`; Address string `json:"address"`; Role string `json:"role"`; Zone string `json:"zone"` }
type Config struct {
    Capacity int64 `json:"capacity_bytes"`; Sync string `json:"sync"`
    Active []string `json:"active_nodes"`; Initial int `json:"initial_shards"`
    AutoSplit bool `json:"automatic_split"`; AutoBalance bool `json:"automatic_balance"`; AutoRepair bool `json:"automatic_repair"`
    SplitBytes int64 `json:"split_bytes"`; HotOps uint64 `json:"split_ops_per_second"`; HotSeconds int `json:"split_hot_seconds"`
}
type Inventory struct { Nodes []Host `json:"nodes"`; Config Config `json:"config"`; Gateways []string `json:"gateway_roles,omitempty"` }
type Shard struct { ID string `json:"id"`; Start []byte `json:"start_b64"`; End []byte `json:"end_b64"`; Epoch uint64 `json:"epoch,string"`; Replicas []string `json:"replicas"`; Leader string `json:"leader"` }
type Placement struct { ID string `json:"id"`; Zone string `json:"zone"`; State string `json:"state"`; KV string `json:"kv"` }
type APIError struct {
    Code      string `json:"code"`
    Message   string `json:"message"`
    Retryable bool   `json:"retryable"`
}
type Operation struct { ID string `json:"id"`; State string `json:"state"`; Epoch uint64 `json:"epoch,string"`; Error *APIError `json:"error"`; Kind string `json:"kind,omitempty"`; Parent string `json:"parent,omitempty"`; From string `json:"from,omitempty"`; To string `json:"to,omitempty"`; Split []byte `json:"split,omitempty"`; First int `json:"first,omitempty"`; Quota *QuotaRequest `json:"quota,omitempty"`; QuotaDecision int `json:"quota_decision,omitempty"` }
type Table struct { Epoch uint64 `json:"epoch,string"`; Shards []Shard `json:"shards"`; Nodes []Placement `json:"nodes"`; Ops []Operation `json:"operations"`; QuotaReady bool `json:"quota_ready,omitempty"` }
func(t *Table) find(key []byte)*Shard {for i:=range t.Shards {s:=&t.Shards[i];if bytes.Compare(key,s.Start)>=0 && (s.End==nil || bytes.Compare(key,s.End)<0){return s}};return nil}
func(t *Table) shard(id string)*Shard{for i:=range t.Shards{if t.Shards[i].ID==id{return &t.Shards[i]}};return nil}
func(t *Table) node(id string)*Placement{for i:=range t.Nodes{if t.Nodes[i].ID==id{return &t.Nodes[i]}};return nil}
func(t *Table) operation(id string)*Operation{for i:=range t.Ops{if t.Ops[i].ID==id{return &t.Ops[i]}};return nil}

type group struct {def Shard; node *replica.Node; eng *engine.Engine; admin *http.ServeMux; ops atomic.Uint64; hot atomic.Int64}
type Service struct {
    inv Inventory; self Host; hosts map[string]Host; controls []string; data []string
    dir string; bind string; transport *tls.Config; materializedKeys bool; waitForReplay bool; catalog *group; schema *proto.Schema; log *server.Logger; meters *server.Metrics
    mu sync.RWMutex; groups map[string]*group; table atomic.Pointer[Table]
    ready atomic.Bool; connections atomic.Int64; refreshes atomic.Uint64; moves atomic.Uint64
    peers sync.Map; adminLock sync.Mutex; unreachable map[string]time.Time; routeMu sync.Mutex; stopping chan struct{}
    kvMu sync.Mutex; kvConns map[net.Conn]struct{}; listeners []net.Listener; kvWG sync.WaitGroup
}
func (s *Service) initial() Table {
    cfg:=s.inv.Config;t:=Table{Epoch:1,Ops:[]Operation{},QuotaReady:true}
    for _,id:=range s.data {h:=s.hosts[id];state:="spare";if slices.Contains(cfg.Active,id){state="active"};t.Nodes=append(t.Nodes,Placement{id,h.Zone,state,h.Address+":7001"})}
    for i:=0;i<cfg.Initial;i++ { var lo=[]byte{};var hi []byte
        if i>0 {lo=[]byte{byte(i*256/cfg.Initial)}};if i+1<cfg.Initial{hi=[]byte{byte((i+1)*256/cfg.Initial)}}
        reps:=[]string{cfg.Active[i%len(cfg.Active)],cfg.Active[(i+1)%len(cfg.Active)],cfg.Active[(i+2)%len(cfg.Active)]}
        if !s.zones(reps) {
            for _,id:=range cfg.Active {
                if s.hosts[id].Zone!=s.hosts[reps[0]].Zone {reps[2]=id;break}
            }
        }
        t.Shards=append(t.Shards,Shard{fmt.Sprintf("s%d",i),lo,hi,1,reps,reps[0]})}
    return t
}
func slot(id string)(int,error){if id=="catalog"{return 0,nil};if len(id)<2||id[0]!='s'{return 0,errors.New("invalid shard")};i,e:=strconv.ParseUint(id[1:],10,16);if e!=nil||i>50000||fmt.Sprint(i)!=id[1:]{return 0,errors.New("invalid shard")};return 1+int(i),nil}
func (s *Service) local(id string)*group{s.mu.RLock();defer s.mu.RUnlock();return s.groups[id]}
func (s *Service) open(def Shard)(*group,error){
    index,err:=slot(def.ID);if err!=nil{return nil,err}
    s.mu.Lock();defer s.mu.Unlock()
    if old:=s.groups[def.ID];old!=nil{return old,nil}
    dir:=filepath.Join(s.dir,def.ID)
    if err=os.MkdirAll(dir,0755);err!=nil{return nil,err}
    names:=s.data;if def.ID=="catalog"{names=s.controls}
    nodes:=make([]replica.NodeInfo,0,len(names))
    for _,id:=range names {
        h:=s.hosts[id]
        peer:=h.Address
        if id==s.self.ID {peer=s.bind}
        nodes=append(nodes,replica.NodeInfo{Name:id,KV:net.JoinHostPort(h.Address,"7001"),
            Admin:net.JoinHostPort(h.Address,"8000"),Peer:net.JoinHostPort(peer,strconv.Itoa(11000+index))})
    }
    eng:=engine.New(s.inv.Config.Capacity)
    n,err:=replica.Open(replica.Config{Self:s.self.ID,Nodes:nodes,Members:def.Replicas,DataDir:dir,Sync:s.inv.Config.Sync!="batch",Engine:eng,Log:s.log,PeerTLS:s.transport,RangeKey:s.placementKey,InitialQuota:s.initialQuota(def.ID),
        CacheBytes:8<<20,Hooks:replica.Hooks{ObserveFsync:s.meters.ObserveFsync,SnapshotDone:s.meters.SnapshotDone,Fatal:func(ev string,e error){s.log.Event("error",ev,e.Error());os.Exit(4)}}})
    if err!=nil {var ce *raftlog.CorruptionError;if errors.As(err,&ce){s.log.Event("error","corruption_detected",ce.Why,"file",ce.File,"offset",ce.Offset);os.Exit(3)};return nil,err}
    if err=n.Start();err!=nil{return nil,err}
    g:=&group{def:def,eng:eng,node:n,admin:http.NewServeMux()}
    n.RegisterAdmin(g.admin,"/internal/raft/"+def.ID)
    if err=saveDefinition(dir,def);err!=nil{n.Stop();return nil,err}
    s.groups[def.ID]=g;return g,nil
}
func saveDefinition(dir string,def Shard)error{
    b,e:=json.Marshal(def);if e!=nil{return e}
    p:=filepath.Join(dir,"group.json");tmp:=p+".new"
    f,e:=os.OpenFile(tmp,os.O_CREATE|os.O_TRUNC|os.O_WRONLY,0644);if e!=nil{return e}
    if _,e=f.Write(b);e==nil{e=f.Sync()};c:=f.Close();if e!=nil{return e};if c!=nil{return c};return os.Rename(tmp,p)
}
func barrier(n *replica.Node)replica.Outcome{ch:=make(chan replica.Outcome,1);n.Read(func(o replica.Outcome){ch<-o});return <-ch}
func propose(n *replica.Node,cmd []byte)replica.Outcome{ch:=make(chan replica.Outcome,1);n.Write(cmd,func(o replica.Outcome){ch<-o});return <-ch}
func (s *Service) rpcCall(id,method string,in,out any,timeout time.Duration)error{
    if _,ok:=s.hosts[id];!ok{return errors.New("unknown peer")}
    var client *rpc.Client
    if x,ok:=s.peers.Load(id);ok{client=x.(*rpc.Client)}else{
        nc,e:=s.dialInternal(net.JoinHostPort(s.hosts[id].Address,"8050"),min(timeout,400*time.Millisecond));if e!=nil{return e}
        fresh:=rpc.NewClient(nc);v,loaded:=s.peers.LoadOrStore(id,fresh);client=v.(*rpc.Client);if loaded{fresh.Close()}}
    call:=client.Go("Storage."+method,in,out,nil)
    select {case <-call.Done:if call.Error!=nil {s.peers.CompareAndDelete(id,client);client.Close()};return call.Error
    case <-time.After(timeout):s.peers.CompareAndDelete(id,client);client.Close();<-call.Done;return errors.New("peer timed out")}
}
