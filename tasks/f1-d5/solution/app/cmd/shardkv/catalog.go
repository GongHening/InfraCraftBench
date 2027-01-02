package main

import (
    "bytes"
    "encoding/json"
    "errors"
    "fmt"
    "net/http"
    "net/http/httptest"
    "path/filepath"
    "slices"
    "strings"
    "time"
    "kvref/internal/engine"
    "kvref/internal/raft"
    "kvref/internal/replica"
)
type CatalogReply struct { Table Table; Version uint64; Leader string; Available bool }
func (a *Internal) Catalog(_ bool,o *CatalogReply)error{
    s:=a.s;if s.catalog==nil{return errors.New("not a controller")}
    g := s.catalog
    before := g.node.Status()
    *o = CatalogReply{Leader: before.Leader}
    if before.Role != raft.RoleLeader || g.node.ReadSync(false).Kind != replica.Done {
        return nil
    }
    ver, data, res, _ := g.eng.Get([]byte("shard-table"))
    // A former leader can be loading a snapshot when the read resumes.
    // A temporarily empty engine must never bootstrap a new catalog.
    if after := g.node.Status(); after.Role != raft.RoleLeader || after.Term != before.Term {
        o.Leader = after.Leader
        return nil
    }
    o.Version = ver
    if res==engine.NotFound{o.Table=s.initial()}else if res==engine.OK{if e:=json.Unmarshal(data,&o.Table);e!=nil{return e}}else{return errors.New("unexpected catalog status")}
    o.Available=true;return nil
}
func(s *Service) fetchCatalog()(*Table,uint64,error){
    order:=append([]string{},s.controls...)
    if s.catalog!=nil{order=append([]string{s.catalog.node.Status().Leader,s.self.ID},order...)}
    tried:=map[string]bool{}
    for len(order)>0 {id:=order[0];order=order[1:];if id==""||tried[id]{continue};tried[id]=true
        var o CatalogReply;var e error
        if id==s.self.ID{e=(&Internal{s}).Catalog(true,&o)}else{e=s.rpcCall(id,"Catalog",true,&o,2500*time.Millisecond)}
        if e==nil&&o.Available {
            // gob normalizes empty slices to nil; the HTTP contract distinguishes an
            // empty start boundary and operation list from null.
            if len(o.Table.Shards)>0 && o.Table.Shards[0].Start==nil {o.Table.Shards[0].Start=[]byte{}}
            if o.Table.Ops==nil {o.Table.Ops=[]Operation{}}
            return &o.Table,o.Version,nil
        }
        if e==nil&&o.Leader!=""{order=append([]string{o.Leader},order...)}
    }
    return nil,0,errors.New("control quorum unavailable")
}
func(s *Service) storeCatalog(t *Table,version uint64)error{
    data,e:=json.Marshal(t);if e!=nil{return e}
    r:=s.catalog.node.WriteSync(replica.EncodePut([]byte("shard-table"),data,true,version,0,false,0,0))
    if r.Kind!=replica.Done||r.Result!=engine.OK{return errors.New("catalog commit did not complete")};s.table.Store(t);return nil
}
type GroupState struct { Leader string; Voters []string; Applied uint64; Leading bool; Used int64; Hot int64; Median []byte; Sealed bool }
func(a *Internal) Status(id string,o *GroupState)error{
    g:=a.s.local(id);if g==nil{return errors.New("shard not present")}
    st:=g.node.Status();o.Leader=st.Leader;o.Leading=st.Role==raft.RoleLeader;o.Voters=st.Members;o.Applied=g.node.Applied()
    _,o.Used,_=g.eng.Stats();o.Hot=g.hot.Load();o.Sealed=g.eng.Fenced()
    if o.Leading&&(o.Used>a.s.inv.Config.SplitBytes||o.Hot>=int64(a.s.inv.Config.HotSeconds)){o.Median=interiorKey(g.def,g.eng.SplitKey())}
    return nil
}
func(s *Service) stateOf(id,shard string)(GroupState,error){var st GroupState;var e error
    if id==s.self.ID{e=(&Internal{s}).Status(shard,&st)}else{e=s.rpcCall(id,"Status",shard,&st,350*time.Millisecond)};return st,e}
func(s *Service) leader(sh Shard)(string,GroupState,error){
    ids:=append([]string{sh.Leader},sh.Replicas...);seen:=map[string]bool{}
    for len(ids)>0 {id:=ids[0];ids=ids[1:];if id==""||seen[id]{continue};seen[id]=true
        st,e:=s.stateOf(id,sh.ID);if e!=nil{continue};if st.Leading{return id,st,nil}
        if st.Leader!=""{ids=append([]string{st.Leader},ids...)}}
    return "",GroupState{},errors.New("shard leader unavailable")
}
type ChildRequest struct { Parent string; Child Shard }
func(a *Internal) Seal(id string,out *uint64)error{g:=a.s.local(id);if g==nil{return errors.New("unknown shard")};if ok,_:=g.node.Leading();!ok{return errors.New("shard leader changed")};index,e:=g.node.Seal();*out=index;return e}
func(a *Internal) Child(q ChildRequest,out *bool)error{
    s:=a.s;if s.local(q.Child.ID)!=nil{*out=true;return nil}
    if _,e:=slot(q.Child.ID);e!=nil{return e}
    if !slices.Contains(q.Child.Replicas,s.self.ID) {*out=true;return nil}
    p:=s.local(q.Parent);if p==nil{return errors.New("no parent on voter")}
    if e:=p.node.Fork(filepath.Join(s.dir,q.Child.ID),q.Child.Start,q.Child.End,q.Child.Replicas,bytes.Equal(q.Child.Start,p.def.Start));e!=nil{return e}
    if _,e:=s.open(q.Child);e!=nil{return e};*out=true;return nil
}
type MemberRequest struct{ ID,Node,Action string }
type MemberReply struct{ Code int; Detail string; Leader string; Cluster ClusterReply }

func (a *Internal) ConfirmLeader(shard string, ready *bool) error {
    g := a.s.local(shard)
    if g == nil {
        return nil
    }
    if leader, _ := g.node.Leading(); leader {
        if result := g.node.ReadSync(false); result.Kind == replica.Done {
            *ready, _ = g.node.Leading()
        }
    }
    return nil
}

func(a *Internal) Member(q MemberRequest,out *MemberReply)error{
    if _,err:=slot(q.ID);err!=nil{return err};if _,ok:=a.s.hosts[q.Node];!ok{return errors.New("unknown node")}
    g:=a.s.local(q.ID);if g==nil{return errors.New("no such shard")};prefix:="/internal/raft/"+q.ID
    view:=g.node.Status()
    out.Leader=view.Leader
    if leading,_:=g.node.Leading();!leading {
        if out.Leader!="" {out.Code=http.StatusTemporaryRedirect} else {out.Code=http.StatusServiceUnavailable}
        return nil
    }
    if q.Action=="add"&&!slices.Contains(view.Members,q.Node) {
        candidate:=g.def
        candidate.Replicas=view.Members
        var opened bool
        if err:=a.s.rpcCall(q.Node,"OpenReplica",candidate,&opened,7*time.Second);err!=nil||!opened {
            out.Code=http.StatusServiceUnavailable
            return nil
        }
    }
    method,path:=http.MethodPost,prefix+"/members"
    switch q.Action{case "remove":method,path=http.MethodDelete,path+"/"+q.Node;case "transfer":path=prefix+"/leader/transfer";case "add":default:return errors.New("invalid membership action")}
    b,_:=json.Marshal(map[string]string{"node":q.Node});r:=httptest.NewRequest(method,path,bytes.NewReader(b));w:=httptest.NewRecorder()
    deadline := time.Now().Add(5 * time.Second)
    g.admin.ServeHTTP(w,r);out.Code,out.Detail=w.Code,w.Body.String()
    if out.Code==http.StatusOK {
        if q.Action == "transfer" {
            // Advertising a new leader can precede durability of its first term entry.
            // Do not complete the handoff until the new leader can confirm a quorum read.
            var ready bool
            remaining := time.Until(deadline)
            if remaining > 0 {
                if q.Node == a.s.self.ID {
                    _ = a.ConfirmLeader(q.ID, &ready)
                } else {
                    _ = a.s.rpcCall(q.Node, "ConfirmLeader", q.ID, &ready, remaining)
                }
            }
            if !ready || time.Now().After(deadline) {
                out.Code = http.StatusGatewayTimeout
                out.Detail = "new leader did not confirm a quorum before the transfer deadline"
                return nil
            }
        }
        out.Cluster,_=a.s.clusterState(g)
    } else if out.Code==http.StatusTemporaryRedirect {
        out.Leader=g.node.Status().Leader
    }
    return nil
}
func(s *Service) change(id string,q MemberRequest)(int,error){
    var r MemberReply;var e error
    if id==s.self.ID{e=(&Internal{s}).Member(q,&r)}else{e=s.rpcCall(id,"Member",q,&r,9*time.Second)}
    if e!=nil{return 503,e};if r.Code!=200{return r.Code,fmt.Errorf("member %s: %s",q.Action,strings.TrimSpace(r.Detail))};return 200,nil
}
func (a *Internal) OpenReplica(def Shard, out *bool) error {
    if a.s.self.Role!="data" {return errors.New("not a data node")}
    if _,err:=a.s.open(def);err!=nil {return err}
    *out=true
    return nil
}
func (s *Service) migrate(t *Table, sh *Shard, src, dst string) error {
    if !s.canMove(*sh,src,dst) {return errors.New("invalid move")}
    if err:=s.reserveMove(t, *sh, dst);err!=nil {return err}
    var opened bool
    if err:=s.rpcCall(dst,"OpenReplica",*sh,&opened,20*time.Second);err!=nil||!opened {
        return errors.New("destination replica could not be opened")
    }
    leader,state,err:=s.leader(*sh)
    if err!=nil {return err}
    if !slices.Contains(state.Voters,dst) {
        if _,err=s.change(leader,MemberRequest{sh.ID,dst,"add"});err!=nil {return err}
    }
    target,err:=s.stateOf(dst,sh.ID)
    if err!=nil||target.Applied<state.Applied{return errors.New("new voter catching up")}
    leader,state,err=s.leader(*sh)
    if err!=nil{return err}
    if leader == src {
        // Prefer a surviving published voter so cached routes stay usable
        // throughout the leadership handoff and removal.
        next := dst
        for _, peer := range sh.Replicas {
            if peer == src {continue}
            replicaState, peerErr := s.stateOf(peer, sh.ID)
            if peerErr == nil && replicaState.Applied+1000 >= state.Applied {
                next = peer
                break
            }
        }
        if _, err = s.change(leader, MemberRequest{sh.ID,next,"transfer"}); err != nil {
            // A voter reachable from the controller can be partitioned
            // from the leader. The destination has caught up directly.
            if next == dst {return err}
            if _, err = s.change(leader, MemberRequest{sh.ID,dst,"transfer"}); err != nil {return err}
        }
        leader,state,err = s.leader(*sh)
        if err != nil || leader == src {return errors.New("handoff to a remaining voter was not confirmed")}
    }
    if slices.Contains(state.Voters,src) {
        if _,err=s.change(leader,MemberRequest{sh.ID,src,"remove"});err!=nil {return err}
    }
    proposed:=*sh
    proposed.Replicas=slices.Clone(sh.Replicas)
    proposed.Replicas[slices.Index(proposed.Replicas,src)]=dst
    leader,state,err=s.leader(proposed)
    if err!=nil||!slices.Contains(proposed.Replicas,leader)||
        len(state.Voters)!=len(proposed.Replicas) {
        return errors.New("waiting for final membership")
    }
    for _,voter:=range state.Voters {
        if !slices.Contains(proposed.Replicas,voter) {return errors.New("unexpected final voter")}
    }
    proposed.Leader=leader
    *sh=proposed
    s.moves.Add(1)
    return nil
}
func(s *Service) split(t *Table,op *Operation)error{
    parent:=t.shard(op.Parent);if parent==nil{return errors.New("missing split parent")}
    leader,state,e:=s.leader(*parent);if e!=nil{return e};var idx uint64
    if !sameVoters(state.Voters,parent.Replicas) {
        if s.confirmVoters(t,parent,leader,state.Voters) {return errPublishVoters}
        return errors.New("split requires published voting members")
    }
    if e=s.rpcCall(leader,"Seal",parent.ID,&idx,3*time.Second);e!=nil{return e}
    left,right:=*parent,*parent;left.ID=fmt.Sprintf("s%d",op.First);right.ID=fmt.Sprintf("s%d",op.First+1)
    left.End,right.Start=op.Split,op.Split;left.Epoch,right.Epoch=t.Epoch+1,t.Epoch+1
    children:=[]Shard{left,right}
    pending:=len(parent.Replicas)*len(children)
    done:=make(chan error,pending)
    for _,child:=range children{
        for _,id:=range child.Replicas {
            go func(){
                var added bool
                err:=s.rpcCall(id,"Child",ChildRequest{parent.ID,child},&added,20*time.Second)
                done<-err
            }()
        }
    }
    var bootstrapErr error
    for range pending {
        if err:=<-done;bootstrapErr==nil {bootstrapErr=err}
    }
    if bootstrapErr!=nil{return bootstrapErr}
    for i,child:=range children {
        leader,_,e:=s.leader(child);if e!=nil{return e};children[i].Leader=leader
    }
    for i,sh:=range t.Shards{if sh.ID==parent.ID{t.Shards=slices.Replace(t.Shards,i,i+1,children...);break}}
    return nil
}
func(s *Service) zones(ids []string)bool{zones:=map[string]bool{};for _,id:=range ids{zones[s.hosts[id].Zone]=true};return len(zones)>=2}
func (s *Service) canMove(sh Shard,src,dst string)bool{
    if !slices.Contains(sh.Replicas,src)||slices.Contains(sh.Replicas,dst){return false};ids:=slices.Clone(sh.Replicas);ids[slices.Index(ids,src)]=dst;return s.zones(ids)
}
func(s *Service) balance(t *Table)(*Shard,string,string){
    counts:=map[string]int{};var active,draining []string
    for _,n:=range t.Nodes{if n.State=="active"{active=append(active,n.ID)}else if n.State=="draining"{draining=append(draining,n.ID)}}
    for _,sh:=range t.Shards{for _,id:=range sh.Replicas{counts[id]++}}
    slices.SortStableFunc(active,func(a,b string)int{return counts[a]-counts[b]})
    sources:=slices.Clone(active);slices.Reverse(sources);sources=append(draining,sources...)
    for _,src:=range sources{for _,dst:=range active{
        if !slices.Contains(draining,src)&&counts[src]-counts[dst]<=1{continue}
        for i,sh:=range t.Shards{if s.canMove(sh,src,dst){return &t.Shards[i],src,dst}}
    }}
    return nil,"",""
}
func(s *Service) applyPending(t *Table,ver uint64,op *Operation)error{
    var err error
    switch op.Kind{case "split":err=s.split(t,op)
        if errors.Is(err, errPublishVoters) {
            // The membership change raced admission. Persist it first
            // and leave the split pending for the next reconciliation.
            t.Epoch++
            return s.storeCatalog(t,ver)
        }
    case "quota":op.QuotaDecision,err=s.rebalanceQuota(t,*op.Quota,op.Epoch)
    case "move":sh:=t.shard(op.Parent);if sh==nil{return errors.New("unknown shard")};err=s.migrate(t,sh,op.From,op.To);sh.Epoch=t.Epoch+1
    case "join","retire":
        sh,src,dst:=s.balance(t)
        if sh!=nil{if err=s.migrate(t,sh,src,dst);err!=nil{return err};t.Epoch++;sh.Epoch=t.Epoch;return s.storeCatalog(t,ver)}
        if !balanced(t){return errors.New("stable placement is not balanced")}
        if op.Kind=="retire"{t.node(op.From).State="retired"}
    }
    if err!=nil{return err}
    t.Epoch++;op.State,op.Epoch="done",t.Epoch;return s.storeCatalog(t,ver)
}
func nextSlot(t *Table)int{n:=0;for _,sh:=range t.Shards{i,_:=slot(sh.ID);n=max(n,i)};for _,o:=range t.Ops{if o.Kind=="split"{n=max(n,o.First+2)}};return n}
func(s *Service) admit(t *Table,ver uint64,op Operation)(Operation,error){
    for _,pending:=range t.Ops{if pending.State=="running"{return Operation{},errors.New("another operation is running")}}
    t.Epoch++;op.ID=fmt.Sprintf("op%d",t.Epoch);op.State="running";op.Epoch=t.Epoch;if op.Kind=="split"{op.First=nextSlot(t)}
    t.Ops=append(t.Ops,op);return op,s.storeCatalog(t,ver)
}
func(s *Service) reconcile(){
    if ok,_:=s.catalog.node.Leading();!ok{return}
    s.adminLock.Lock();defer s.adminLock.Unlock()
    t,ver,e:=s.fetchCatalog();if e!=nil{return}
    for i:=range t.Ops{if t.Ops[i].State=="running"{
        if err:=s.applyPending(t,ver,&t.Ops[i]);err!=nil {
            s.log.Event("warn","placement_pending",err.Error(),"operation",t.Ops[i].ID)
        }
        return
    }}
    if !t.QuotaReady {
        if err:=s.enableQuota(t,ver);err!=nil{
            s.log.Event("warn","quota_pending",err.Error())
        }
        return
    }
    changed:=false
    for i:=range t.Shards {sh:=&t.Shards[i];id,st,e:=s.leader(*sh);if e!=nil{continue}
        if !s.stableVoters(t,id,st.Voters){continue}
        if !sameVoters(sh.Replicas,st.Voters) {
            if !s.confirmVoters(t,sh,id,st.Voters){continue}
            changed=true
        } else if id!=sh.Leader {sh.Leader=id;sh.Epoch=t.Epoch+1;changed=true}
        if !changed && s.inv.Config.AutoSplit && (st.Used>s.inv.Config.SplitBytes || st.Hot>=int64(s.inv.Config.HotSeconds)) && len(st.Median)>0 && bytes.Compare(st.Median,sh.Start)>0 && (sh.End==nil||bytes.Compare(st.Median,sh.End)<0){_,_=s.admit(t,ver,Operation{Kind:"split",Parent:sh.ID,Split:st.Median});return}}
    if changed||ver==0 {t.Epoch++;_ = s.storeCatalog(t,ver);return}
    if s.inv.Config.AutoBalance {
        now:=time.Now()
        live:=s.observeData(t,now)
        if repair,ok:=s.repairCandidate(t,live,now);ok {
            _,_=s.admit(t,ver,repair)
            return
        }
    }
}
