// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package service

import (
    "context"
    "encoding/base64"
    "encoding/json"
    "errors"
    "fmt"
    "hash/fnv"
    "math"
    "net/http"
    "sort"
    "strconv"
    "strings"
    "time"
    "infracraftbench.local/harborstone/internal/store"
)

type recordQuery struct {
    Key string `json:"key"`
    RequestID string `json:"request_id,omitempty"`
}
type foundRecord struct { Found bool; Record Record }
type foundReceipt struct { Found bool; Receipt Receipt }
type keyState struct { Version uint64; Digest string; Pending *Record `json:",omitempty"` }
type sessionState struct { Key string; Digest string; Response Response; Pending bool }

func stripe(key string) uint32 { h:=fnv.New32a(); h.Write([]byte(key)); return h.Sum32()%256 }
func decimal(value string,allowZero bool) bool {
    n,err:=strconv.ParseUint(value,10,64)
    return err==nil && (allowZero || n>0) && strconv.FormatUint(n,10)==value
}

func validate(q Request) (string,bool) {
    key,err:=StorageKey(q); if err!=nil { return "",false }
    switch q.Op {
    case "get","object_get": return key,true
    case "put","delete","object_put","object_delete":
    default: return "",false
    }
    if !decimal(q.Sequence,false) || q.Session=="" || len(q.Session)>128 || strings.ContainsAny(q.Session,"/\x00") || (q.ExpectedVersion!="" && !decimal(q.ExpectedVersion,true)) { return "",false }
    limit:=1024*1024; if strings.HasPrefix(q.Op,"object_") { limit=16*1024*1024 }
    value,err:=base64.StdEncoding.Strict().DecodeString(q.Value)
    return key,err==nil && len(value)<=limit && base64.StdEncoding.EncodeToString(value)==q.Value
}
func metadata(db *store.DB,key string,out any) (bool,error) {
    b,err:=db.Get(key)
    if errors.Is(err,store.ErrMissing) { return false,nil }
    if err!=nil { return false,err }
    return true,json.Unmarshal(b,out)
}

func (s *Server) readReplica(w http.ResponseWriter,r *http.Request) {
    var q recordQuery
    if !decode(w,r,&q) { return }
    if r.URL.Path=="/internal/get" { s.backendReads.Add(1) }
    rec,err:=s.read(q.Key)
    if err!=nil && !errors.Is(err,store.ErrMissing) { reply(w,503,fail("IO_ERROR",false,false)); return }
    reply(w,200,foundRecord{err==nil,rec})
}

func (s *Server) lookupReceipt(w http.ResponseWriter,r *http.Request) {
    var q recordQuery
    if !decode(w,r,&q) { return }
    var rec Receipt
    found,err:=metadata(s.DB,q.Key,&rec)
    if err!=nil { reply(w,503,fail("IO_ERROR",false,false)); return }
    reply(w,200,foundReceipt{found,rec})
}

// Callers hold the session stripe. An unkeyed v0 receipt can be upgraded
// once its original record (or a matching keyed receipt) supplies the key.
func (s *Server) checkReceipt(sk string, want Receipt) (bool,error) {
    var existing Receipt
    found,err:=metadata(s.DB,sk,&existing)
    if err!=nil || !found { return false,err }
    if existing.Digest!=want.Digest || existing.Response!=want.Response ||
        (existing.Key!="" && existing.Key!=want.Key) {
        return false,errors.New("session conflict during replication")
    }
    return existing.Key!="",nil
}

func (s *Server) install(rec Record) error {
    if rec.SessionKey!="" {
        session:=&s.sessions[stripe(rec.SessionKey)]; session.Lock(); defer session.Unlock()
    }
    lock:=&s.locks[stripe(rec.Key)]; lock.Lock(); defer lock.Unlock()
    local,err:=s.read(rec.Key)
    if err!=nil && !errors.Is(err,store.ErrMissing) { return err }
    if local.Version==rec.Version && local.Digest!=rec.Digest { return errors.New("conflicting value at the same version") }
    var receipt []byte
    if rec.SessionKey!="" {
        entry:=Receipt{Key:rec.Key,Digest:rec.Digest,Response:rec.Response}
        found,err:=s.checkReceipt(rec.SessionKey,entry)
        if err!=nil { return err }
        if found && local.Version>=rec.Version { return nil }
        receipt,err=json.Marshal(entry); if err!=nil { return err }
    }
    if local.Version>=rec.Version {
        // A delayed replica write can fill an older receipt without
        // overwriting the current value or resurrecting a tombstone.
        if rec.SessionKey!="" { return s.DB.PutPair(rec.SessionKey,receipt,"",nil) }
        return nil
    }
    data,err:=json.Marshal(rec); if err!=nil { return err }
    return s.DB.PutPair(rec.Key,data,rec.SessionKey,receipt)
}

func (s *Server) replicate(w http.ResponseWriter,r *http.Request) {
    var rec Record
    if r.URL.Path=="/internal/repair/apply" { r.Body=s.repairReader(r.Context(),r.Body) }
    if !decode(w,r,&rec) { return }
    if rec.Key=="" || rec.Version==0 { reply(w,400,fail("INVALID_REQUEST",true,false)); return }
    if err:=s.install(rec); err!=nil { reply(w,503,fail("IO_ERROR",false,false)); return }
    reply(w,200,Response{Status:"ok",Definite:true})
}

func available(v clusterView,route Route,includeIsolated bool) []string {
    ids:=make([]string,0,3)
    for _,id:=range append([]string{route.Leader},route.Replicas...) {
        exists:=false
        for _,previous:=range ids { if previous==id { exists=true } }
        if exists { continue }
        for _,n:=range v.Nodes {
            if n.ID==id && n.Reachable && (includeIsolated || n.Health!="isolated") { ids=append(ids,id); break }
        }
    }
    return ids
}

func (s *Server) query(ctx context.Context,id,endpoint string,q recordQuery) (Record,error) {
    var response foundRecord
    if err:=s.call(ctx,s.node(id).URL+endpoint,q,&response); err!=nil { return Record{},err }
    if !response.Found { return Record{},nil }
    if response.Record.Key!=q.Key || response.Record.Version==0 { return Record{},errors.New("invalid data record") }
    return response.Record,nil
}

// An existing v0 database may have no gateway index. Intersect the old write
// quorum, pick the largest version, and synchronize that version before returning
// a mixed quorum result. Empty keys have never had a mutation.
func (s *Server) recoverOld(ctx context.Context,v clusterView,route Route,q recordQuery,clientRead bool) (Record,error) {
    ids:=available(v,route,false)
    if !clientRead && len(ids)<2 { ids=available(v,route,true) }
    if len(ids)<2 { return Record{},errors.New("read quorum unavailable") }
    endpoint:="/internal/lookup"; if clientRead { endpoint="/internal/get" }
    type result struct { rec Record; err error }
    ch:=make(chan result,len(ids))
    readCtx,cancel:=context.WithCancel(ctx); defer cancel()
    for _,id:=range ids[:2] {
        go func(id string){ rec,err:=s.query(readCtx,id,endpoint,q); ch<-result{rec,err} }(id)
    }
    var found []Record
    for range ids[:2] { x:=<-ch; if x.err==nil { found=append(found,x.rec) } }
    if len(found)<2 && len(ids)>2 {
        rec,err:=s.query(ctx,ids[2],endpoint,q); if err==nil { found=append(found,rec) }
    }
    if len(found)<2 { return Record{},errors.New("read quorum unavailable") }
    sort.Slice(found,func(i,j int)bool{return found[i].Version>found[j].Version})
    highest:=found[0]
    if highest.Version>0 && found[1].Version!=highest.Version {
        if _,err:=s.copyQuorum(ctx,v,route,highest); err!=nil { return Record{},err }
    } else if highest.Version!=0 && found[1].Digest!=highest.Digest { return Record{},errors.New("conflicting legacy versions") }
    if highest.Version>0 {
        state,_:=json.Marshal(keyState{Version:highest.Version,Digest:highest.Digest})
        if err:=s.DB.PutPair("meta/"+q.Key,state,"",nil); err!=nil { return Record{},err }
    }
    return highest,nil
}

func (s *Server) oldReceipt(ctx context.Context,v clusterView,sk string) (Receipt,bool,error) {
    type answer struct { id string; entry foundReceipt; err error }
    nodes:=s.dataNodes()
    ch:=make(chan answer,len(nodes))
    readCtx,cancel:=context.WithCancel(ctx); defer cancel()
    for _,node:=range nodes {
        go func(n Node){ var entry foundReceipt; err:=s.call(readCtx,n.URL+"/internal/receipt",recordQuery{Key:sk},&entry); ch<-answer{n.ID,entry,err} }(node)
    }
    reached:=map[string]bool{}
    for range nodes {
        a:=<-ch; if a.err!=nil { continue }
        if a.entry.Found { return a.entry.Receipt,true,nil }
        reached[a.id]=true
        covered:=true
        for _,r:=range v.Routes {
            n:=0; for _,id:=range r.Replicas { if reached[id] { n++ } }
            if n<2 { covered=false; break }
        }
        if covered { return Receipt{},false,nil }
    }
    return Receipt{},false,errors.New("legacy session quorum unavailable")
}

func (s *Server) copyQuorum(ctx context.Context,v clusterView,route Route,rec Record) ([]string,error) {
    type result struct{ id string; ok bool }
    // When a healthy pair is available, both must have persisted the
    // operation before acknowledgment. A slow third copy goes through the
    // paced outbox. Fall back to all replicas if a second peer is down.
    replicas:=available(v,route,false)
    if len(replicas)<2 { replicas=route.Replicas }
    replies:=make(chan result,len(replicas))
    for _,id:=range replicas {
        go func(id string){
            var response Response
            err:=s.call(ctx,s.node(id).URL+"/internal/replicate",rec,&response)
            replies<-result{id,err==nil && response.Status=="ok"}
        }(id)
    }
    copied:=map[string]bool{}
    var grace <-chan time.Time
    for n:=0;n<len(replicas);n++ {
        select {
        case r:=<-replies:
            if r.ok { copied[r.id]=true }
            if len(copied)==2 && grace==nil { grace=time.After(3*time.Millisecond) }
        case <-grace: n=len(replicas)
        case <-ctx.Done(): n=len(replicas)
        }
    }
    if len(copied)<2 { return nil,errors.New("write quorum unavailable") }
    var missing []string
    for _,id:=range route.Replicas { if !copied[id] { missing=append(missing,id) } }
    return missing,nil
}

func (s *Server) finish(ctx context.Context,v clusterView,route Route,rec Record) error {
    missing,err:=s.copyQuorum(ctx,v,route,rec); if err!=nil { return err }
    encoded,_:=json.Marshal(rec)
    for _,id:=range missing {
        name:=fmt.Sprintf("outbox/%s/%s/%020d",id,rec.Key,rec.Version)
        if err:=s.DB.PutPair(name,encoded,"",nil); err!=nil { return err }
    }
    state,_:=json.Marshal(keyState{Version:rec.Version,Digest:rec.Digest})
    receipt,_:=json.Marshal(sessionState{Key:rec.Key,Digest:rec.Digest,Response:rec.Response})
    return s.DB.PutPair("meta/"+rec.Key,state,"receipt/"+rec.SessionKey,receipt)
}

func (s *Server) entry(ctx context.Context,v clusterView,route Route,key string) (keyState,bool,error) {
    var st keyState
    found,err:=metadata(s.DB,"meta/"+key,&st)
    if err==nil && st.Pending!=nil {
        if err=s.finish(ctx,v,route,*st.Pending); err==nil { st.Pending=nil }
    }
    return st,found,err
}

func asResponse(rec Record) Response {
    if rec.Version==0 || rec.Deleted { return fail("NOT_FOUND",true,false) }
    return Response{Status:"ok",Definite:true,Value:rec.Value,Version:strconv.FormatUint(rec.Version,10)}
}

func (s *Server) get(ctx context.Context,v clusterView,r Route,q recordQuery) Response {
    st,found,err:=s.entry(ctx,v,r,q.Key)
    if err!=nil { return fail("UNAVAILABLE",true,true) }
    if !found {
        rec,err:=s.recoverOld(ctx,v,r,q,true)
        if err!=nil { return fail("UNAVAILABLE",true,true) }
        return asResponse(rec)
    }
    for _,id:=range available(v,r,false) {
        rec,err:=s.query(ctx,id,"/internal/get",q)
        if err==nil && rec.Version==st.Version && rec.Digest==st.Digest { return asResponse(rec) }
    }
    return fail("UNAVAILABLE",true,true)
}

func (s *Server) mutate(ctx context.Context,v clusterView,r Route,q Request,key string) Response {
    sk:="session/"+q.Session+"/"+q.Sequence
    sig:=digest(q)
    // Complete a pending mutation before observing either its key or receipt.
    st,found,err:=s.entry(ctx,v,r,key)
    if err!=nil { return fail("UNAVAILABLE",false,true) }
    var previous sessionState
    exists,err:=metadata(s.DB,"receipt/"+sk,&previous)
    if err!=nil { return fail("IO_ERROR",false,false) }
    if exists {
        if previous.Digest!=sig { return fail("SESSION_CONFLICT",true,false) }
        if previous.Pending { return fail("UNAVAILABLE",false,true) }
        return previous.Response
    }
    legacy,exists,err:=s.oldReceipt(ctx,v,sk)
    if err!=nil { return fail("UNAVAILABLE",true,true) }
    if exists {
        if legacy.Digest!=sig { return fail("SESSION_CONFLICT",true,false) }
        return legacy.Response
    }
    if !found {
        record,err:=s.recoverOld(ctx,v,r,recordQuery{Key:key},false)
        if err!=nil { return fail("UNAVAILABLE",true,true) }
        st.Version=record.Version
    }
    if q.ExpectedVersion!="" && q.ExpectedVersion!=strconv.FormatUint(st.Version,10) { return fail("CONFLICT",true,false) }
    if st.Version==math.MaxUint64 { return fail("CONFLICT",true,false) }
    result:=Response{Status:"ok",Definite:true,Version:strconv.FormatUint(st.Version+1,10)}
    record:=Record{Key:key,Value:q.Value,Version:st.Version+1,Deleted:strings.HasSuffix(q.Op,"delete"),SessionKey:sk,Digest:sig,Response:result}
    intent,_:=json.Marshal(keyState{Version:record.Version,Digest:sig,Pending:&record})
    reserved,_:=json.Marshal(sessionState{Key:key,Digest:sig,Response:result,Pending:true})
    if err=s.DB.PutPair("meta/"+key,intent,"receipt/"+sk,reserved); err!=nil { return fail("IO_ERROR",false,false) }
    if err=s.finish(ctx,v,r,record); err!=nil { return fail("UNAVAILABLE",false,true) }
    return result
}

func (s *Server) gateway(w http.ResponseWriter,r *http.Request) {
    var q Request; if !decode(w,r,&q) { return }
    key,ok:=validate(q); if !ok { reply(w,400,fail("INVALID_REQUEST",true,false)); return }
    ctx,cancel:=context.WithTimeout(r.Context(),8*time.Second); defer cancel()
    v,err:=s.currentView(ctx); if err!=nil { reply(w,200,fail("UNAVAILABLE",true,true)); return }
    read:=q.Op=="get" || q.Op=="object_get"
    if !read {
        session:=&s.sessions[stripe(q.Session)]; session.Lock(); defer session.Unlock()
    }
    lock:=&s.locks[stripe(key)]; lock.Lock(); defer lock.Unlock()
    route:=v.Routes[shard(key)]
    if read {
        reply(w,200,s.get(ctx,v,route,recordQuery{key,r.Header.Get("X-Request-ID")})); return
    }
    reply(w,200,s.mutate(ctx,v,route,q,key))
}
