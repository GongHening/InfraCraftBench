// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package service

import (
    "bytes"
    "context"
    "encoding/json"
    "errors"
    "io"
    "net/http"
    "sort"
    "strconv"
    "strings"
    "sync"
    "sync/atomic"
    "time"
    "infracraftbench.local/harborstone/internal/store"
)

const bytesPerSecond = 12_000_000
const wireChunk = 32 * 1024

type pace struct { mu sync.Mutex; next time.Time }
func (p *pace) wait(ctx context.Context,n int) error {
    p.mu.Lock()
    now:=time.Now(); if p.next.Before(now) { p.next=now }
    start:=p.next; p.next=start.Add(time.Duration(int64(n)*int64(time.Second)/bytesPerSecond)); p.mu.Unlock()
    wait:=time.Until(start); if wait<=0 { return ctx.Err() }
    timer:=time.NewTimer(wait); defer timer.Stop()
    select { case <-ctx.Done(): return ctx.Err(); case <-timer.C:return nil }
}

type pacedBody struct { ctx context.Context; body io.ReadCloser; budget *pace; count *atomic.Uint64 }
func (p *pacedBody) Read(b []byte) (int,error) {
    if len(b)>wireChunk { b=b[:wireChunk] }
    n,err:=p.body.Read(b)
    if n>0 {
        p.count.Add(uint64(n))
        if e:=p.budget.wait(p.ctx,n); e!=nil { return n,e }
    }
    return n,err
}
func (p *pacedBody) Close() error { return p.body.Close() }
func (s *Server) repairReader(ctx context.Context,r io.ReadCloser) io.ReadCloser {
    return &pacedBody{ctx,r,&s.repairBudget,&s.repairReceived}
}

func (s *Server) repairRequest(ctx context.Context,url string,input,output any) error {
    data,err:=json.Marshal(input); if err!=nil { return err }
    request,err:=http.NewRequestWithContext(ctx,"POST",url,&pacedBody{ctx,io.NopCloser(bytes.NewReader(data)),&s.repairBudget,&s.repairSent})
    if err!=nil { return err }
    request.Header.Set("Content-Type","application/json")
    request.ContentLength=int64(len(data))
    // Per-transfer context is supplied by the repair job, independently of
    // foreground RPC timeouts; a large valid object can take multiple seconds.
    client:=http.Client{Transport:s.client.Transport}
    res,err:=client.Do(request); if err!=nil { return err }
    body:=s.repairReader(ctx,res.Body); defer body.Close()
    if res.StatusCode!=200 { return errors.New("repair peer unavailable") }
    return json.NewDecoder(io.LimitReader(body,24*1024*1024)).Decode(output)
}

func (s *Server) repairReply(w http.ResponseWriter,r *http.Request,v any) {
    data,err:=json.Marshal(v); if err!=nil { reply(w,503,fail("IO_ERROR",false,false)); return }
    w.Header().Set("Content-Type","application/json")
    body:=&pacedBody{r.Context(),io.NopCloser(bytes.NewReader(data)),&s.repairBudget,&s.repairSent}
    _,_=io.Copy(w,body)
}

type listQuery struct {
    Prefix,After,Target string
    History bool
}
type recordHeader struct {
    Key string
    Version uint64
    SessionKey string `json:",omitempty"`
    Receipt *Receipt `json:",omitempty"`
}
type listPage struct { Rows []recordHeader; After string }

func (s *Server) assigned(key,target string) bool {
    for _,id:=range s.defaultRoutes()[shard(key)].Replicas {
        if id==target { return true }
    }
    return false
}

func (s *Server) listRecords(w http.ResponseWriter,r *http.Request) {
    var q listQuery; r.Body=s.repairReader(r.Context(),r.Body)
    if !decode(w,r,&q) { return }
    prefix:=q.Prefix
    if q.History { prefix="session/" }
    if (q.Prefix!="kv/" && q.Prefix!="obj/") || (q.After!="" && !strings.HasPrefix(q.After,prefix)) || s.node(q.Target).Role!="data" {
        reply(w,400,fail("INVALID_REQUEST",true,false)); return
    }
    rows,err:=s.DB.Page(prefix,q.After); if err!=nil { reply(w,503,fail("IO_ERROR",false,false)); return }
    page:=listPage{}
    for key,encoded:=range rows {
        // Advance even past a page containing only other shards or namespaces.
        if key>page.After { page.After=key }
        var meta recordHeader
        if q.History {
            var receipt Receipt
            if json.Unmarshal(encoded,&receipt)!=nil { reply(w,503,fail("IO_ERROR",false,false)); return }
            // A v0 receipt without a placement key remains available for
            // legacy lookups. Do not guess its shard from the session ID.
            if !strings.HasPrefix(receipt.Key,q.Prefix) || !s.assigned(receipt.Key,q.Target) { continue }
            version,err:=strconv.ParseUint(receipt.Response.Version,10,64)
            if err!=nil || version==0 { reply(w,503,fail("IO_ERROR",false,false)); return }
            meta=recordHeader{Key:receipt.Key,Version:version,SessionKey:key,Receipt:&receipt}
        } else {
            if !s.assigned(key,q.Target) { continue }
            if json.Unmarshal(encoded,&meta)!=nil || meta.Key!=key { reply(w,503,fail("IO_ERROR",false,false)); return }
        }
        page.Rows=append(page.Rows,meta)
    }
    sort.Slice(page.Rows,func(i,j int)bool{return page.Rows[i].Key<page.Rows[j].Key})
    s.repairReply(w,r,page)
}

func (s *Server) installReceipt(sk string,entry Receipt) error {
    session:=&s.sessions[stripe(sk)]; session.Lock(); defer session.Unlock()
    found,err:=s.checkReceipt(sk,entry)
    if err!=nil || found { return err }
    data,err:=json.Marshal(entry); if err!=nil { return err }
    return s.DB.PutPair(sk,data,"",nil)
}

func (s *Server) fetchRecord(w http.ResponseWriter,r *http.Request) {
    var q recordQuery; r.Body=s.repairReader(r.Context(),r.Body)
    if !decode(w,r,&q) { return }
    rec,err:=s.read(q.Key)
    if err!=nil { reply(w,503,fail("UNAVAILABLE",true,true)); return }
    s.repairReply(w,r,rec)
}

func (s *Server) repair(w http.ResponseWriter,r *http.Request) {
    var q struct{ Source,Prefix string }
    if !decode(w,r,&q) { return }
    src:=s.node(q.Source)
    if src.Role!="data" || src.ID==s.Self.ID || (q.Prefix!="kv/" && q.Prefix!="obj/") { reply(w,400,fail("INVALID_REQUEST",true,false)); return }
    s.repairMu.Lock(); defer s.repairMu.Unlock()
    copied:=0
    // Rebuild from a data peer even when the original gateway and its
    // outbox are gone. Receipt repair is a separate pass: matching the
    // latest version says nothing about earlier operations on this key.
    for _,history:=range []bool{false,true} {
        query:=listQuery{Prefix:q.Prefix,Target:s.Self.ID,History:history}
        for {
            var page listPage
            if err:=s.repairRequest(r.Context(),src.URL+"/internal/repair/list",query,&page); err!=nil {
                reply(w,503,fail("UNAVAILABLE",true,true)); return
            }
            if page.After=="" { break }
            if page.After<=query.After { reply(w,503,fail("IO_ERROR",false,false)); return }
            for _,item:=range page.Rows {
                if !strings.HasPrefix(item.Key,q.Prefix) || !s.assigned(item.Key,s.Self.ID) || item.Version==0 ||
                    history!=(item.Receipt!=nil) || (history && (!strings.HasPrefix(item.SessionKey,"session/") ||
                    item.Receipt.Key!=item.Key || item.Receipt.Response.Version!=strconv.FormatUint(item.Version,10))) {
                    reply(w,503,fail("IO_ERROR",false,false)); return
                }
                local,err:=s.read(item.Key)
                if err!=nil && !errors.Is(err,store.ErrMissing) { reply(w,503,fail("IO_ERROR",false,false)); return }
                // A write may arrive at the source between the two scans.
                // Cover that version before publishing its receipt locally.
                if local.Version<item.Version {
                    var rec Record
                    if err:=s.repairRequest(r.Context(),src.URL+"/internal/repair/fetch",recordQuery{Key:item.Key},&rec); err!=nil || rec.Key!=item.Key || rec.Version<item.Version {
                        reply(w,503,fail("UNAVAILABLE",true,true)); return
                    }
                    if err:=s.install(rec); err!=nil { reply(w,503,fail("IO_ERROR",false,false)); return }
                    local=rec
                    copied++
                }
                if history {
                    if local.Version==item.Version && (local.SessionKey!=item.SessionKey || local.Digest!=item.Receipt.Digest || local.Response!=item.Receipt.Response) {
                        reply(w,503,fail("IO_ERROR",false,false)); return
                    }
                    if err:=s.installReceipt(item.SessionKey,*item.Receipt); err!=nil { reply(w,503,fail("IO_ERROR",false,false)); return }
                }
            }
            query.After=page.After
        }
    }
    reply(w,200,map[string]any{"status":"ok","records":copied})
}

// A missed third durable copy is journalled at the gateway before it acknowledges
// the quorum. Replay is idempotent and uses the same repair ingress as manual jobs.
func (s *Server) deliverBacklog(ctx context.Context) {
    ticker:=time.NewTicker(time.Second); defer ticker.Stop()
    cursor:=""
    for {
        select { case <-ctx.Done():return; case <-ticker.C: }
        rows,err:=s.DB.Page("outbox/",cursor); if err!=nil || len(rows)==0 { cursor=""; continue }
        keys:=make([]string,0,len(rows)); for key:=range rows { keys=append(keys,key) }; sort.Strings(keys)
        for _,key:=range keys {
            if ctx.Err()!=nil { return }
            var rec Record; parts:=strings.SplitN(key,"/",3)
            if len(parts)!=3 || json.Unmarshal(rows[key],&rec)!=nil { continue }
            var result Response
            request,cancel:=context.WithTimeout(ctx,10*time.Second)
            err:=s.repairRequest(request,s.node(parts[1]).URL+"/internal/repair/apply",rec,&result)
            cancel()
            if err==nil && result.Status=="ok" { _=s.DB.Delete(key) }
            cursor=key
        }
    }
}
