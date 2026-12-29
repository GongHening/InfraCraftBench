// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Cinder edge service, before the incident remediation.
package main

import (
    "bufio"
    "bytes"
    "crypto/rand"
    "encoding/hex"
    "encoding/json"
    "fmt"
    "io"
    "log"
    "net/http"
    "os"
    "strconv"
    "strings"
    "sync"
    "sync/atomic"
    "time"
)

type Tenant struct { ID string `json:"id"`; Key string `json:"api_key"`; RPM int `json:"rpm"` }
type Replica struct { Node string `json:"node"`; URL string `json:"url"`; Release string `json:"release"` }
type Config struct { Tenants []Tenant `json:"tenants"`; Replicas []Replica `json:"replicas"`; Billing string `json:"billing"` }
type Window struct { second int64; used int }
type Server struct { cfg Config; cursor atomic.Uint64; requests atomic.Uint64; retries atomic.Uint64; mu sync.Mutex; quota map[string]Window }
type Event struct { Kind string `json:"kind"`; Prompt int `json:"prompt_tokens"`; Completion int `json:"completion_tokens"`; Index int `json:"index"`; Content string `json:"content"`; Finish string `json:"finish_reason"`; Release string `json:"release"` }
func identifier() string {var b [16]byte; if _,err:=rand.Read(b[:]);err!=nil{panic(err)};return hex.EncodeToString(b[:])}
func sendJSON(w http.ResponseWriter,status int,body any) {w.Header().Set("Content-Type","application/json");w.WriteHeader(status);_ = json.NewEncoder(w).Encode(body)}
func fail(w http.ResponseWriter,status int,code string) {if status==429||status==503{w.Header().Set("Retry-After","1")};sendJSON(w,status,map[string]any{"error":map[string]any{"type":"server_error","code":code,"message":code}})}
func (s *Server) authenticate(r *http.Request)(Tenant,bool){for _,t:=range s.cfg.Tenants{if r.Header.Get("Authorization")=="Bearer "+t.Key{return t,true}};return Tenant{},false}
func (s *Server) quotaOK(t Tenant)bool{
    s.mu.Lock();defer s.mu.Unlock();now:=time.Now().Unix()/60;v:=s.quota[t.ID];if v.second!=now{v=Window{second:now}}
    v.used++;s.quota[t.ID]=v;return t.RPM==0||v.used<=t.RPM
}
func number(m map[string]any,key string,fallback int)int{v,ok:=m[key];if !ok{return fallback};n,err:=strconv.Atoi(fmt.Sprint(v));if err!=nil{return -1};return n}
func validate(m map[string]any)bool{
    n:=number(m,"max_tokens",64);if n<1||n>2048{return false}
    messages,ok:=m["messages"].([]any);if !ok||len(messages)==0||len(messages)>128{return false}
    for _,raw:=range messages{message,ok:=raw.(map[string]any);if !ok{return false};role,_:=message["role"].(string);text,ok:=message["content"].(string);if !ok||strings.ContainsRune(text,0)||!strings.Contains("|system|user|assistant|","|"+role+"|"){return false}}
    return true
}
func (s *Server) pick(release string)(Replica,bool){
    choices:=make([]Replica,0);for _,r:=range s.cfg.Replicas{if r.Release==release{choices=append(choices,r)}}
    if len(choices)==0{return Replica{},false}
    // Heartbeat-based membership predates per-replica queue telemetry.
    return choices[(s.cursor.Add(1)-1)%uint64(len(choices))],true
}
func emit(w http.ResponseWriter,value any)error{b,err:=json.Marshal(value);if err!=nil{return err};_,err=fmt.Fprintf(w,"data: %s\n\n",b);if f,ok:=w.(http.Flusher);ok{f.Flush()};return err}
func chunk(id,model string,index int,delta any,finish any)map[string]any{return map[string]any{"id":id,"object":"chat.completion.chunk","created":time.Now().Unix(),"model":model,"choices":[]any{map[string]any{"index":0,"delta":delta,"finish_reason":finish}},"s2_index":index}}
func (s *Server) charge(tenant,key,tag,model string,admitted int64,prompt,completion int){
    body,_:=json.Marshal(map[string]any{"tenant":tenant,"key":key,"request_id":tag,"model":model,"admitted_ms":admitted,"prompt_tokens":prompt,"completion_tokens":completion})
    // This queue retries delivery; the receiver historically treated every row as new.
    for i:=0;i<3;i++{response,err:=(&http.Client{Timeout:2*time.Second}).Post(s.cfg.Billing+"/internal/usage","application/json",bytes.NewReader(body));if err==nil{io.Copy(io.Discard,response.Body);response.Body.Close();if response.StatusCode==200{return}};time.Sleep(50*time.Millisecond)}
}
func (s *Server) chat(w http.ResponseWriter,r *http.Request){
    if r.Method!="POST"{fail(w,405,"method");return};tenant,ok:=s.authenticate(r);if !ok{w.Header().Set("WWW-Authenticate","Bearer");fail(w,401,"invalid_api_key");return}
    var body map[string]any;decoder:=json.NewDecoder(http.MaxBytesReader(w,r.Body,1048576));decoder.UseNumber();if decoder.Decode(&body)!=nil||!validate(body){fail(w,400,"invalid_request");return}
    model,_:=body["model"].(string);release:=model;if release=="sim-7b"{release="sim-7b-v1"};if _,ok=s.pick(release);!ok{fail(w,404,"model_not_found");return}
    if !s.quotaOK(tenant){fail(w,429,"rate_limit");return}
    tag:=r.Header.Get("X-IDD-Request-Id");if tag==""{tag="req:"+identifier()};if len(tag)>64||strings.IndexFunc(tag,func(c rune)bool{return !(c>='a'&&c<='z'||c>='A'&&c<='Z'||c>='0'&&c<='9'||strings.ContainsRune("._:/@=+-",c))})>=0{fail(w,400,"invalid_request_id");return}
    key:=r.Header.Get("Idempotency-Key");if key==""{key=identifier()}
    stream,_:=body["stream"].(bool);includeUsage:=false;if opts,ok:=body["stream_options"].(map[string]any);ok{includeUsage,_=opts["include_usage"].(bool)}
    payload,_:=json.Marshal(body);admitted:=time.Now().UnixMilli();s.requests.Add(1)
    var response *http.Response
    for attempt:=0;attempt<3;attempt++{
        replica,_:=s.pick(release);request,_:=http.NewRequest("POST",replica.URL+"/generate",bytes.NewReader(payload))
        request.Header.Set("Content-Type","application/json");request.Header.Set("X-IDD-Request-Id",tag)
        // Legacy edge watchdog is independent of the caller and of device queue age.
        candidate,err:=(&http.Client{Timeout:10*time.Second}).Do(request)
        if err==nil&&candidate.StatusCode==200{response=candidate;break}
        if candidate!=nil{io.Copy(io.Discard,candidate.Body);candidate.Body.Close()}
        if attempt<2{s.retries.Add(1);time.Sleep(10*time.Millisecond)}
    }
    if response==nil{fail(w,503,"replicas_busy");return};defer response.Body.Close()
    id:="chatcmpl-"+identifier();text:=strings.Builder{};prompt,count:=0,0;finish:="";started:=false
    scanner:=bufio.NewScanner(response.Body);scanner.Buffer(make([]byte,4096),1048576)
    for scanner.Scan(){
        var event Event;if json.Unmarshal(scanner.Bytes(),&event)!=nil{break}
        switch event.Kind{
        case "start":prompt=event.Prompt;if stream{w.Header().Set("Content-Type","text/event-stream");w.Header().Set("Cache-Control","no-cache");w.Header().Set("X-IDD-Release",release);w.WriteHeader(200);started=true;if emit(w,chunk(id,release,-1,map[string]any{"role":"assistant"},nil))!=nil{return}}
        case "token":count++;text.WriteString(event.Content);if stream{if emit(w,chunk(id,release,event.Index,map[string]any{"content":event.Content},nil))!=nil{go s.charge(tenant.ID,key,tag,model,admitted,prompt,count);return}}
        case "done":finish=event.Finish
        case "error":if stream&&started{_ = emit(w,map[string]any{"error":map[string]any{"type":"server_error","message":"engine failure"}})}
        }
    }
    if finish==""{if !started{fail(w,503,"engine_incomplete")};if started&&count>0{go s.charge(tenant.ID,key,tag,model,admitted,prompt,count)};return}
    usage:=map[string]int{"prompt_tokens":prompt,"completion_tokens":count,"total_tokens":prompt+count}
    if stream{
        _ = emit(w,chunk(id,release,count,map[string]any{},finish));if includeUsage{_ = emit(w,map[string]any{"id":id,"object":"chat.completion.chunk","created":time.Now().Unix(),"model":release,"choices":[]any{},"usage":usage})};_,_ = io.WriteString(w,"data: [DONE]\n\n");if f,ok:=w.(http.Flusher);ok{f.Flush()}
    }else{sendJSON(w,200,map[string]any{"id":id,"object":"chat.completion","created":time.Now().Unix(),"model":release,"choices":[]any{map[string]any{"index":0,"message":map[string]any{"role":"assistant","content":text.String()},"finish_reason":finish}},"usage":usage})}
    go s.charge(tenant.ID,key,tag,model,admitted,prompt,count)
}
func (s *Server) routes(w http.ResponseWriter,r *http.Request){sendJSON(w,200,map[string]any{"replicas":s.cfg.Replicas})}
func main(){
    raw:=os.Getenv("S2_CONFIG");var cfg Config;if json.Unmarshal([]byte(raw),&cfg)!=nil||len(cfg.Replicas)==0{log.Fatal("S2_CONFIG required")}
    s:=&Server{cfg:cfg,quota:make(map[string]Window)};mux:=http.NewServeMux();mux.HandleFunc("/v1/chat/completions",s.chat);mux.HandleFunc("/admin/v1/replicas",s.routes)
    mux.HandleFunc("/healthz",func(w http.ResponseWriter,r *http.Request){io.WriteString(w,"ok")})
    mux.HandleFunc("/readyz",func(w http.ResponseWriter,r *http.Request){for _,replica:=range s.cfg.Replicas{resp,err:=(&http.Client{Timeout:time.Second}).Get(replica.URL+"/healthz");if err!=nil{fail(w,503,"engine_not_ready");return};resp.Body.Close();if resp.StatusCode!=200{fail(w,503,"engine_not_ready");return}};sendJSON(w,200,map[string]bool{"ready":true})})
    mux.HandleFunc("/metrics",func(w http.ResponseWriter,r *http.Request){fmt.Fprintf(w,"s2_gateway_requests_total %d\ns2_gateway_retries_total %d\n",s.requests.Load(),s.retries.Load())})
    bind:=os.Getenv("S2_LISTEN");if bind==""{bind="0.0.0.0:8000"};log.Fatal((&http.Server{Addr:bind,Handler:mux,ReadHeaderTimeout:5*time.Second}).ListenAndServe())
}
