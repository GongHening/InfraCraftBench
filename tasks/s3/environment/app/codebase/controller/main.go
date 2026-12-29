// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Juniper v0 job manager and worker process agent. One fixed four-rank gang.
// Persistence and directory-based checkpoint discovery predate manifest fencing.
package main

import (
    "bytes"
    "encoding/json"
    "errors"
    "fmt"
    "io"
    "log"
    "net/http"
    "os"
    "os/exec"
    "path/filepath"
    "sort"
    "strconv"
    "strings"
    "sync"
    "syscall"
    "time"
)

type Node struct { ID string `json:"id"`; Role string `json:"role"`; Address string `json:"address"`; Port int `json:"api_port"` }
type Topology struct { Nodes []Node `json:"nodes"`; IO string `json:"io_address"` }
type Checkpoint struct { Interval int `json:"interval_steps"`; Keep int `json:"keep_last"` }
type Spec struct {
    Name string `json:"name"`; Tenant string `json:"tenant"`; Team string `json:"team"`
    Script string `json:"script"`; Args []string `json:"args"`; W int `json:"world_size"`
    Steps int `json:"max_steps"`; Seed int64 `json:"seed"`; Checkpoint Checkpoint `json:"checkpoint"`
    OnError string `json:"on_checkpoint_error"`; Priority int `json:"priority"`; Data string `json:"data"`
    PadMB int `json:"state_pad_mb"`; QuotaGB float64 `json:"ckpt_quota_gb"`
}
type Job struct { ID string `json:"id"`; State string `json:"state"`; Attempt string `json:"attempt_id"`; Spec Spec `json:"spec"`; Events []map[string]any `json:"events"`; Metrics map[int]map[string]float64 `json:"metrics"`; Cancel bool `json:"-"` }
type Launch struct { ID string `json:"job_id"`; Attempt string `json:"attempt_id"`; Rank int `json:"rank"`; Resume *int `json:"resume_step"`; Spec Spec `json:"spec"`; Rendezvous string `json:"rendezvous"`; API string `json:"controller_api"` }
type Worker struct { JobID string `json:"job_id"`; Attempt string `json:"attempt_id"`; PID int `json:"pid"`; Running bool `json:"running"`; Exit *int `json:"exit_code"`; cmd *exec.Cmd }
var mu sync.Mutex
var jobs = map[string]*Job{}
var worker Worker
var topology Topology
var local Node
var client = &http.Client{Timeout: 10 * time.Second}

func getenv(key, fallback string) string { if v := os.Getenv(key); v != "" { return v }; return fallback }
func dataRoot() string { return getenv("IDD_DATA_DIR", "/data") }
func ckptRoot() string { return getenv("IDD_CKPT_ROOT", "/shared/ckpt") }
func url(node Node) string { return fmt.Sprintf("http://%s:%d", node.Address, node.Port) }
func response(w http.ResponseWriter, status int, value any) { w.Header().Set("Content-Type", "application/json"); w.WriteHeader(status); _ = json.NewEncoder(w).Encode(value) }
func decode(r *http.Request, v any) error { defer r.Body.Close(); decoder := json.NewDecoder(io.LimitReader(r.Body, 1048577)); decoder.DisallowUnknownFields(); if err := decoder.Decode(v); err != nil { return err }; var extra any; if decoder.Decode(&extra) != io.EOF { return errors.New("trailing JSON") }; return nil }
func validate(s Spec) error {
    if s.Name == "" || len(s.Name) > 96 || s.Tenant != "default" || s.Team != "default" || s.Script != "/opt/idd/train/train.py" || s.Args == nil || len(s.Args) != 0 || s.W != 4 || s.Steps < 1 || s.Steps > 10000 || s.Seed < 0 || s.Checkpoint.Interval < 1 || s.Checkpoint.Interval > 10000 || s.Checkpoint.Keep < 1 || s.Checkpoint.Keep > 16 || (s.OnError != "retry" && s.OnError != "fail") || s.Priority != 0 || s.Data != "corpus-v1" || s.PadMB != 1536 || s.QuotaGB < 8 || s.QuotaGB > 100 {
        return errors.New("invalid job")
    }; return nil
}
func saveJob(j *Job) {
    path := filepath.Join(dataRoot(), "jobs", j.ID); _ = os.MkdirAll(path, 0700)
    value, _ := json.Marshal(j); _ = os.WriteFile(filepath.Join(path, "record.json.tmp"), value, 0600)
    _ = os.Rename(filepath.Join(path, "record.json.tmp"), filepath.Join(path, "record.json"))
}
func event(j *Job, kind string, detail any) { j.Events = append(j.Events, map[string]any{"type":kind,"detail":detail,"at_unix_ns":time.Now().UnixNano()}); saveJob(j) }
func checkpoints(id string) []int {
    // Legacy catalog: directory creation announces availability. No content scan.
    result := []int{}; entries, _ := os.ReadDir(filepath.Join(ckptRoot(), id))
    for _, entry := range entries { if entry.IsDir() { if n, err := strconv.Atoi(entry.Name()); err == nil && n >= 0 { result = append(result, n) } } }
    sort.Ints(result); return result
}
func post(endpoint string, body any, out any) error {
    encoded, err := json.Marshal(body); if err != nil { return err }
    reply, err := client.Post(endpoint, "application/json", bytes.NewReader(encoded)); if err != nil { return err }; defer reply.Body.Close()
    if reply.StatusCode != 200 { return fmt.Errorf("worker response %d", reply.StatusCode) }
    if out != nil { return json.NewDecoder(reply.Body).Decode(out) }; _, err = io.Copy(io.Discard, reply.Body); return err
}
func workers() []Node { var result []Node; for _, node := range topology.Nodes { if node.Role == "worker" { result = append(result, node) } }; sort.Slice(result, func(i,j int) bool { return result[i].ID < result[j].ID }); return result }
func stopGang(nodes []Node) { for _, node := range nodes { _ = post(url(node)+"/worker/stop", map[string]any{}, nil) } }
func runJob(j *Job) {
    nodes := workers()
    if len(nodes) != 4 { mu.Lock(); j.State = "FAILED"; event(j,"launch_failed","four workers unavailable"); mu.Unlock(); return }
    for generation := 0; generation < 20; generation++ {
        mu.Lock(); if j.Cancel { j.State = "CANCELLED"; saveJob(j); mu.Unlock(); return }
        j.Attempt = fmt.Sprintf("%s-a%d",j.ID,generation); j.State = "RUNNING"
        committed := checkpoints(j.ID); var resume *int
        if len(committed) > 0 { chosen := committed[len(committed)-1]; resume = &chosen }
        attempt := j.Attempt; event(j,"attempt_started", map[string]any{"attempt_id":attempt,"resume_step":resume}); mu.Unlock()
        rendezvous := fmt.Sprintf("tcp://%s:29500", nodes[0].Address)
        launched := true
        for rank, node := range nodes {
            request := Launch{ID:j.ID,Attempt:attempt,Rank:rank,Resume:resume,Spec:j.Spec,Rendezvous:rendezvous,API:url(local)}
            if err := post(url(node)+"/worker/start",request,nil); err != nil { launched = false; break }
        }
        if !launched { stopGang(nodes); time.Sleep(time.Second); continue }
        failed := false
        for {
            time.Sleep(500*time.Millisecond); mu.Lock(); cancelled := j.Cancel; mu.Unlock()
            if cancelled { stopGang(nodes); mu.Lock(); j.State = "CANCELLED"; event(j,"cancelled",nil); mu.Unlock(); return }
            done := 0
            for _, node := range nodes {
                reply, err := client.Get(url(node)+"/worker/status")
                if err != nil { failed = true; break }
                var state Worker; err = json.NewDecoder(reply.Body).Decode(&state); reply.Body.Close()
                if err != nil || state.Attempt != attempt { failed = true; break }
                if !state.Running { if state.Exit == nil || *state.Exit != 0 { failed = true; break }; done++ }
            }
            if failed { break }
            if done == 4 { mu.Lock(); j.State="COMPLETED"; event(j,"completed",nil); mu.Unlock(); return }
        }
        stopGang(nodes); mu.Lock(); event(j,"attempt_failed",attempt); mu.Unlock(); time.Sleep(time.Second)
    }
    mu.Lock(); j.State="FAILED"; event(j,"restart_budget_exhausted",nil); mu.Unlock()
}
func workerStart(w http.ResponseWriter,r *http.Request) {
    var launch Launch
    if r.Method != "POST" || decode(r,&launch) != nil || validate(launch.Spec) != nil || launch.Rank < 0 || launch.Rank >= 4 { response(w,400,map[string]string{"error":"invalid_launch"}); return }
    mu.Lock(); defer mu.Unlock()
    if worker.Running { response(w,409,map[string]string{"error":"busy"}); return }
    directory := filepath.Join(dataRoot(),"jobs",launch.ID); if err := os.MkdirAll(directory,0700); err != nil { response(w,500,map[string]string{"error":err.Error()}); return }
    config, _ := json.Marshal(launch.Spec); specPath := filepath.Join(directory,"job.json")
    if err := os.WriteFile(specPath,config,0600); err != nil { response(w,500,map[string]string{"error":err.Error()}); return }
    _ = os.Remove(filepath.Join(dataRoot(),"stop-training"))
    command := exec.Command(getenv("IDTRAIN_PYTHON","/opt/infracraftbench/torch-venv/bin/python"),launch.Spec.Script,"--job",specPath)
    resume := ""; if launch.Resume != nil { resume = strconv.Itoa(*launch.Resume) }
    command.Env = append(os.Environ(),"IDTRAIN_JOB_SPEC="+specPath,"IDTRAIN_JOB_ID="+launch.ID,"IDTRAIN_ATTEMPT_ID="+launch.Attempt,
        "IDTRAIN_RANK="+strconv.Itoa(launch.Rank),"IDTRAIN_WORLD_SIZE=4","IDTRAIN_RESUME_STEP="+resume,
        "IDTRAIN_RENDEZVOUS="+launch.Rendezvous,"TRAIN_API_URL="+launch.API,"IDTRAIN_IO_ADDRESS="+topology.IO,
        "PYTHONPATH=/opt/app/codebase:/opt/idd/train","OMP_NUM_THREADS=1","MKL_NUM_THREADS=1","MKL_CBWR=AVX2",
        "ATEN_CPU_CAPABILITY=avx2","ONEDNN_MAX_CPU_ISA=AVX2","PYTHONHASHSEED=0")
    command.SysProcAttr = &syscall.SysProcAttr{Setpgid:true}
    output, err := os.OpenFile(filepath.Join(directory,launch.Attempt+".log"),os.O_CREATE|os.O_WRONLY|os.O_APPEND,0600)
    if err != nil { response(w,500,map[string]string{"error":err.Error()}); return }
    command.Stdout=output; command.Stderr=output
    if err = command.Start(); err != nil { output.Close(); response(w,500,map[string]string{"error":err.Error()}); return }
    worker=Worker{JobID:launch.ID,Attempt:launch.Attempt,PID:command.Process.Pid,Running:true,cmd:command}
    go func(){ err := command.Wait(); output.Close(); code := 0; if err != nil { code = command.ProcessState.ExitCode(); if code == 0 { code = 1 } }; mu.Lock(); if worker.cmd == command { worker.Running=false; worker.Exit=&code }; mu.Unlock() }()
    response(w,200,map[string]int{"pid":command.Process.Pid})
}
func workerStop(w http.ResponseWriter,r *http.Request) { mu.Lock(); if worker.Running { _ = syscall.Kill(-worker.PID,syscall.SIGKILL) }; mu.Unlock(); response(w,200,map[string]bool{"ok":true}) }
func route(w http.ResponseWriter,r *http.Request) {
    if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" { response(w,200,map[string]bool{"ok":true}); return }
    if local.Role == "worker" {
        switch r.URL.Path { case "/worker/start":workerStart(w,r); case "/worker/stop":workerStop(w,r); case "/worker/status":mu.Lock(); response(w,200,worker); mu.Unlock(); default:response(w,404,map[string]string{"error":"not_found"}) }; return
    }
    if strings.HasPrefix(r.URL.Path,"/internal/jobs/") && strings.HasSuffix(r.URL.Path,"/metrics") {
        var value struct { Step int `json:"step"`; Metrics map[string]float64 `json:"metrics"` }
        parts := strings.Split(r.URL.Path,"/"); if decode(r,&value) != nil { response(w,400,map[string]string{"error":"invalid_metrics"}); return }
        mu.Lock(); defer mu.Unlock(); j:=jobs[parts[3]]; if j==nil { response(w,404,map[string]string{"error":"not_found"}); return }; j.Metrics[value.Step]=value.Metrics; saveJob(j); response(w,200,map[string]bool{"ok":true}); return
    }
    if r.URL.Path == "/api/v1/jobs" && r.Method == "POST" {
        var spec Spec; if err:=decode(r,&spec); err!=nil || validate(spec)!=nil { response(w,400,map[string]string{"error":"invalid_job"}); return }
        mu.Lock(); defer mu.Unlock()
        for _, j:=range jobs { if j.State=="RUNNING" || j.State=="QUEUED" { response(w,409,map[string]string{"error":"busy"}); return } }
        id:=fmt.Sprintf("job-%d",time.Now().UnixNano()); j:=&Job{ID:id,State:"QUEUED",Spec:spec,Events:[]map[string]any{},Metrics:map[int]map[string]float64{}}
        jobs[id]=j; event(j,"submitted",nil); go runJob(j); response(w,201,j); return
    }
    parts:=strings.Split(strings.Trim(r.URL.Path,"/"),"/")
    if len(parts)<4 || strings.Join(parts[:3],"/")!="api/v1/jobs" { response(w,404,map[string]string{"error":"not_found"}); return }
    mu.Lock(); defer mu.Unlock(); j:=jobs[parts[3]]; if j==nil { response(w,404,map[string]string{"error":"not_found"}); return }
    if len(parts)==4 && r.Method=="GET" { response(w,200,j); return }
    if len(parts)==5 { switch parts[4] { case "metrics":response(w,200,j.Metrics); return; case "events":response(w,200,j.Events); return; case "checkpoints":response(w,200,map[string]any{"job_id":j.ID,"steps":checkpoints(j.ID)}); return; case "cancel":if r.Method=="POST" { j.Cancel=true; saveJob(j); response(w,200,map[string]bool{"accepted":true}); return } } }
    response(w,404,map[string]string{"error":"not_found"})
}
func main() {
    payload,err:=os.ReadFile(getenv("IDD_TOPOLOGY_FILE","/run/idd/topology.json")); if err!=nil { log.Fatal(err) }
    if err=json.Unmarshal(payload,&topology); err!=nil { log.Fatal(err) }
    for _,node:=range topology.Nodes { if node.ID==os.Getenv("IDD_NODE_ID") { local=node } }
    if local.ID=="" || (local.Role!="controller" && local.Role!="worker") { log.Fatal("controller/worker node identity missing") }
    if local.Role=="controller" { paths,_:=filepath.Glob(filepath.Join(dataRoot(),"jobs","*","record.json")); for _,path:=range paths { var j Job; payload,err:=os.ReadFile(path); if err==nil && json.Unmarshal(payload,&j)==nil { jobs[j.ID]=&j; if j.State=="RUNNING" || j.State=="QUEUED" { go runJob(&j) } } } }
    server:=http.Server{Addr:fmt.Sprintf(":%d",local.Port),Handler:http.HandlerFunc(route),ReadHeaderTimeout:5*time.Second}
    log.Fatal(server.ListenAndServe())
}
