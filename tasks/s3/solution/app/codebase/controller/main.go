// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Juniper's controller and worker agents supervise one fixed four-rank gang.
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
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"
)

type Node struct {
	ID      string `json:"id"`
	Role    string `json:"role"`
	Address string `json:"address"`
	Port    int    `json:"api_port"`
}
type Topology struct {
	Nodes []Node `json:"nodes"`
	IO    string `json:"io_address"`
}
type Checkpoint struct {
	Interval int `json:"interval_steps"`
	Keep     int `json:"keep_last"`
}
type Spec struct {
	Name       string     `json:"name"`
	Tenant     string     `json:"tenant"`
	Team       string     `json:"team"`
	Script     string     `json:"script"`
	Args       []string   `json:"args"`
	W          int        `json:"world_size"`
	Steps      int        `json:"max_steps"`
	Seed       int64      `json:"seed"`
	Checkpoint Checkpoint `json:"checkpoint"`
	OnError    string     `json:"on_checkpoint_error"`
	Priority   int        `json:"priority"`
	Data       string     `json:"data"`
	PadMB      int        `json:"state_pad_mb"`
	QuotaGB    float64    `json:"ckpt_quota_gb"`
}
type Job struct {
	ID      string                     `json:"id"`
	State   string                     `json:"state"`
	Attempt string                     `json:"attempt_id"`
	Spec    Spec                       `json:"spec"`
	Events  []map[string]any           `json:"events"`
	Metrics map[int]map[string]float64 `json:"metrics"`
	Cancel  bool                       `json:"-"`
	IOError string                     `json:"-"`
}

// Record is a job on disk. A restarted controller must still know why the job has to end.
type Record struct {
	*Job
	Cancel  bool   `json:"cancel_requested"`
	IOError string `json:"checkpoint_error"`
}
type Launch struct {
	ID         string `json:"job_id"`
	Attempt    string `json:"attempt_id"`
	Rank       int    `json:"rank"`
	Resume     *int   `json:"resume_step"`
	Spec       Spec   `json:"spec"`
	Rendezvous string `json:"rendezvous"`
	API        string `json:"controller_api"`
}
type Worker struct {
	JobID   string `json:"job_id"`
	Attempt string `json:"attempt_id"`
	PID     int    `json:"pid"`
	Running bool   `json:"running"`
	Alive   bool   `json:"alive"`
	Exit    *int   `json:"exit_code"`
	cmd     *exec.Cmd
}

var mu sync.Mutex
var jobs = map[string]*Job{}
var worker Worker
var shuttingDown bool
var topology Topology
var local Node
var client = &http.Client{Timeout: 10 * time.Second}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
func dataRoot() string     { return getenv("IDD_DATA_DIR", "/data") }
func url(node Node) string { return fmt.Sprintf("http://%s:%d", node.Address, node.Port) }
func response(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func decode(r *http.Request, v any) error {
	defer r.Body.Close()
	decoder := json.NewDecoder(io.LimitReader(r.Body, 1048577))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(v); err != nil {
		return err
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return errors.New("trailing JSON")
	}
	return nil
}
func (s *Spec) UnmarshalJSON(payload []byte) error {
	// A missing numeric field is different from the valid value zero.
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(payload, &raw); err != nil {
		return err
	}
	for _, key := range []string{"name", "tenant", "team", "script", "args", "world_size", "max_steps", "seed", "checkpoint", "on_checkpoint_error", "priority", "data", "state_pad_mb", "ckpt_quota_gb"} {
		if raw[key] == nil || string(raw[key]) == "null" {
			return fmt.Errorf("missing required field %s", key)
		}
	}
	type wireSpec Spec
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var value wireSpec
	if err := decoder.Decode(&value); err != nil {
		return err
	}
	*s = Spec(value)
	return nil
}
func validate(s Spec) error {
	padMB, minQuotaGB := 1536, 8.0
	if os.Getenv("IDD_CHECKPOINT_PROFILE") == "juniper-single-host-v4" {
		// single-host.md replaces these two limits.
		padMB, minQuotaGB = 16, 0.225
	}
	if s.Name == "" || utf8.RuneCountInString(s.Name) > 96 || s.Tenant != "default" || s.Team != "default" || s.Script != "/opt/idd/train/train.py" || s.Args == nil || len(s.Args) != 0 || s.W != 4 || s.Steps < 1 || s.Steps > 10000 || s.Seed < 0 || s.Checkpoint.Interval < 1 || s.Checkpoint.Interval > 10000 || s.Checkpoint.Keep < 1 || s.Checkpoint.Keep > 16 || (s.OnError != "retry" && s.OnError != "fail") || s.Priority != 0 || s.Data != "corpus-v1" || s.PadMB != padMB || s.QuotaGB < minQuotaGB || s.QuotaGB > 100 {
		return errors.New("invalid job")
	}
	return nil
}
func saveJob(j *Job) {
	path := filepath.Join(dataRoot(), "jobs", j.ID)
	_ = os.MkdirAll(path, 0700)
	value, _ := json.Marshal(Record{Job: j, Cancel: j.Cancel, IOError: j.IOError})
	_ = os.WriteFile(filepath.Join(path, "record.json.tmp"), value, 0600)
	_ = os.Rename(filepath.Join(path, "record.json.tmp"), filepath.Join(path, "record.json"))
}
func event(j *Job, kind string, detail any) {
	j.Events = append(j.Events, map[string]any{"type": kind, "detail": detail, "at_unix_ns": time.Now().UnixNano()})
	saveJob(j)
}

type Selection struct {
	Resume   *int             `json:"resume_step"`
	Rejected []map[string]any `json:"rejected"`
}

var storageClient = &http.Client{Timeout: 120 * time.Second}

func storage(job, action string, body any, out any) error {
	endpoint := "http://" + topology.IO + "/v2/" + job + "/" + action
	var resp *http.Response
	var err error
	if body == nil {
		resp, err = client.Get(endpoint)
	} else {
		value, marshalErr := json.Marshal(body)
		if marshalErr != nil {
			return marshalErr
		}
		resp, err = storageClient.Post(endpoint, "application/json", bytes.NewReader(value))
	}
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return fmt.Errorf("storage %d: %s", resp.StatusCode, data)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}
func post(endpoint string, body any, out any) error {
	encoded, err := json.Marshal(body)
	if err != nil {
		return err
	}
	reply, err := client.Post(endpoint, "application/json", bytes.NewReader(encoded))
	if err != nil {
		return err
	}
	defer reply.Body.Close()
	if reply.StatusCode != 200 {
		return fmt.Errorf("worker response %d", reply.StatusCode)
	}
	if out != nil {
		return json.NewDecoder(reply.Body).Decode(out)
	}
	_, err = io.Copy(io.Discard, reply.Body)
	return err
}
func workers() []Node {
	var result []Node
	for _, node := range topology.Nodes {
		if node.Role == "worker" {
			result = append(result, node)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}
func stopGang(nodes []Node) {
	var stopping sync.WaitGroup
	for _, node := range nodes {
		stopping.Add(1)
		go func(n Node) { defer stopping.Done(); _ = post(url(n)+"/worker/stop", map[string]any{}, nil) }(node)
	}
	stopping.Wait()
}

// A quota may accommodate a new generation beside the newest commit but
// still be too small to keep the requested history at the end of the job.
func retainedTail(spec Spec, steps []int) bool {
	available := make(map[int]bool, len(steps))
	for _, step := range steps {
		available[step] = true
	}
	last, interval := spec.Steps-1, spec.Checkpoint.Interval
	if !available[last] {
		return false
	}
	step := last/interval*interval - 1
	for kept := 1; kept < spec.Checkpoint.Keep && step >= 0; kept++ {
		if !available[step] {
			return false
		}
		step -= interval
	}
	return true
}

// endJob takes the write authority from the last cohort before it reports the terminal state.
// BlobStore can still hold a complete upload of that cohort, which must not take effect later.
func endJob(j *Job, state, cause string) {
	for storage(j.ID, "end", map[string]any{}, nil) != nil {
		time.Sleep(200 * time.Millisecond)
	}
	if state == "COMPLETED" {
		var catalog struct {
			Steps []int `json:"steps"`
		}
		for storage(j.ID, "catalog", nil, &catalog) != nil {
			time.Sleep(200 * time.Millisecond)
		}
		if !retainedTail(j.Spec, catalog.Steps) {
			state, cause = "FAILED", "retention_failed"
		}
	}
	mu.Lock()
	j.State = state
	event(j, cause, nil)
	mu.Unlock()
	releaseJob(j.ID)
}

// releaseJob lets the I/O node settle and clean up what the last cohort of an ended job left.
func releaseJob(id string) {
	for storage(id, "switch", map[string]any{"attempt_id": nil}, nil) != nil {
		time.Sleep(time.Second)
	}
}
func runJob(j *Job) {
	nodes := workers()
	if len(nodes) != 4 {
		endJob(j, "FAILED", "launch_failed")
		return
	}
	// A restarted controller first joins the old worker processes. Every new
	// cohort then receives a freshly persisted storage lease and rendezvous.
	stopGang(nodes)
	var pending string
	for generation := 0; generation < 20; generation++ {
		mu.Lock()
		cancelled, ioerr := j.Cancel, j.IOError
		mu.Unlock()
		if cancelled {
			endJob(j, "CANCELLED", "cancelled")
			return
		}
		if ioerr != "" {
			endJob(j, "FAILED", "checkpoint_failed")
			return
		}
		// Retrying a switch after a lost reply must claim the same write epoch.
		if pending == "" {
			pending = fmt.Sprintf("%s-a%d-%d", j.ID, generation, time.Now().UnixNano())
		}
		attempt := pending
		var selected Selection
		if err := storage(j.ID, "switch", map[string]any{"attempt_id": attempt, "spec": j.Spec}, &selected); err != nil {
			time.Sleep(200 * time.Millisecond)
			generation--
			continue
		}
		pending = ""
		mu.Lock()
		for _, rejection := range selected.Rejected {
			event(j, "checkpoint_rejected", rejection)
		}
		j.Attempt = attempt
		j.State = "RUNNING"
		event(j, "attempt_started", map[string]any{"attempt_id": attempt, "resume_step": selected.Resume})
		mu.Unlock()
		rendezvous := fmt.Sprintf("tcp://%s:%d", nodes[0].Address, 29500+generation)
		launched := true
		for rank, node := range nodes {
			request := Launch{ID: j.ID, Attempt: attempt, Rank: rank, Resume: selected.Resume, Spec: j.Spec, Rendezvous: rendezvous, API: url(local)}
			if err := post(url(node)+"/worker/start", request, nil); err != nil {
				launched = false
				break
			}
		}
		for launched {
			time.Sleep(100 * time.Millisecond)
			mu.Lock()
			cancelled, ioerr = j.Cancel, j.IOError
			mu.Unlock()
			if cancelled || ioerr != "" {
				break
			}
			done := 0
			for _, node := range nodes {
				reply, err := client.Get(url(node) + "/worker/status")
				if err != nil {
					launched = false
					break
				}
				var state Worker
				err = json.NewDecoder(reply.Body).Decode(&state)
				reply.Body.Close()
				if err != nil || state.Attempt != attempt {
					launched = false
					break
				}
				if !state.Running {
					if state.Exit == nil || *state.Exit != 0 {
						launched = false
						break
					}
					done++
				}
			}
			if done == 4 {
				endJob(j, "COMPLETED", "completed")
				return
			}
		}
		stopGang(nodes)
		mu.Lock()
		cancelled, ioerr = j.Cancel, j.IOError
		if !cancelled && ioerr == "" {
			event(j, "attempt_failed", attempt)
		}
		mu.Unlock()
		if cancelled {
			endJob(j, "CANCELLED", "cancelled")
			return
		}
		if ioerr != "" {
			endJob(j, "FAILED", "checkpoint_failed")
			return
		}
	}
	endJob(j, "FAILED", "restart_budget_exhausted")
}
func workerStart(w http.ResponseWriter, r *http.Request) {
	var launch Launch
	if r.Method != "POST" || decode(r, &launch) != nil || validate(launch.Spec) != nil || launch.Rank < 0 || launch.Rank >= 4 {
		response(w, 400, map[string]string{"error": "invalid_launch"})
		return
	}
	mu.Lock()
	defer mu.Unlock()
	if worker.Running || shuttingDown {
		response(w, 409, map[string]string{"error": "busy"})
		return
	}
	directory := filepath.Join(dataRoot(), "jobs", launch.ID)
	if err := os.MkdirAll(directory, 0700); err != nil {
		response(w, 500, map[string]string{"error": err.Error()})
		return
	}
	config, _ := json.Marshal(launch.Spec)
	specPath := filepath.Join(directory, "job.json")
	if err := os.WriteFile(specPath, config, 0600); err != nil {
		response(w, 500, map[string]string{"error": err.Error()})
		return
	}
	_ = os.Remove(filepath.Join(dataRoot(), "stop-training"))
	command := exec.Command(getenv("IDTRAIN_PYTHON", "/opt/infracraftbench/torch-venv/bin/python"), launch.Spec.Script, "--job", specPath)
	resume := ""
	if launch.Resume != nil {
		resume = strconv.Itoa(*launch.Resume)
	}
	command.Env = append(os.Environ(), "IDTRAIN_JOB_SPEC="+specPath, "IDTRAIN_JOB_ID="+launch.ID, "IDTRAIN_ATTEMPT_ID="+launch.Attempt,
		"IDTRAIN_RANK="+strconv.Itoa(launch.Rank), "IDTRAIN_WORLD_SIZE=4", "IDTRAIN_RESUME_STEP="+resume,
		"IDTRAIN_RENDEZVOUS="+launch.Rendezvous, "TRAIN_API_URL="+launch.API, "IDTRAIN_IO_ADDRESS="+topology.IO,
		"PYTHONPATH=/opt/app/codebase:/opt/idd/train", "OMP_NUM_THREADS=1", "MKL_NUM_THREADS=1", "MKL_CBWR=AVX2",
		"ATEN_CPU_CAPABILITY=avx2", "ONEDNN_MAX_CPU_ISA=AVX2", "PYTHONHASHSEED=0",
		// A worker has one CPU. Park idle runtime threads and reuse the heap
		// across repeated tensor allocations instead of trimming it each step.
		"OMP_WAIT_POLICY=PASSIVE", "KMP_BLOCKTIME=0", "MALLOC_ARENA_MAX=2",
		"MALLOC_MMAP_THRESHOLD_=33554432", "MALLOC_TRIM_THRESHOLD_=134217728")
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	output, err := os.OpenFile(filepath.Join(directory, launch.Attempt+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		response(w, 500, map[string]string{"error": err.Error()})
		return
	}
	command.Stdout = output
	command.Stderr = output
	if err = command.Start(); err != nil {
		output.Close()
		response(w, 500, map[string]string{"error": err.Error()})
		return
	}
	worker = Worker{JobID: launch.ID, Attempt: launch.Attempt, PID: command.Process.Pid, Running: true, cmd: command}
	go func() {
		err := command.Wait()
		output.Close()
		code := 0
		if err != nil {
			code = command.ProcessState.ExitCode()
			if code == 0 {
				code = 1
			}
		}
		mu.Lock()
		if worker.cmd == command {
			worker.Running = false
			worker.Exit = &code
		}
		mu.Unlock()
	}()
	response(w, 200, map[string]int{"pid": command.Process.Pid})
}

// processAlive asks the kernel. Running changes only once the agent has reaped the process.
func processAlive(pid int) bool {
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return false
	}
	// The state follows the command name, which can contain parentheses itself.
	fields := strings.Fields(string(stat[bytes.LastIndexByte(stat, ')')+1:]))
	return len(fields) > 0 && fields[0] != "Z" && fields[0] != "X"
}

// stopTraining kills the local training group and returns when it is gone.
func stopTraining() {
	mu.Lock()
	leader := worker.cmd
	if worker.Running {
		_ = syscall.Kill(-worker.PID, syscall.SIGKILL)
	}
	mu.Unlock()
	for {
		mu.Lock()
		alive := worker.Running && worker.cmd == leader
		mu.Unlock()
		if !alive {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}
func route(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
		response(w, 200, map[string]bool{"ok": true})
		return
	}
	if local.Role == "worker" {
		switch r.URL.Path {
		case "/worker/start":
			workerStart(w, r)
		case "/worker/stop":
			stopTraining()
			response(w, 200, map[string]bool{"ok": true})
		case "/worker/status":
			mu.Lock()
			status := worker
			mu.Unlock()
			status.Alive = status.Running && processAlive(status.PID)
			response(w, 200, status)
		default:
			response(w, 404, map[string]string{"error": "not_found"})
		}
		return
	}
	if strings.HasPrefix(r.URL.Path, "/internal/jobs/") && strings.HasSuffix(r.URL.Path, "/checkpoint-error") && r.Method == "POST" {
		var value struct {
			Attempt string `json:"attempt_id"`
			Error   string `json:"error"`
		}
		parts := strings.Split(r.URL.Path, "/")
		if len(parts) != 5 || decode(r, &value) != nil {
			response(w, 400, map[string]string{"error": "invalid_error"})
			return
		}
		mu.Lock()
		defer mu.Unlock()
		j := jobs[parts[3]]
		if j == nil || j.Attempt != value.Attempt || j.Spec.OnError != "fail" {
			response(w, 409, map[string]string{"error": "obsolete_attempt"})
			return
		}
		if j.IOError == "" {
			j.IOError = value.Error
			event(j, "checkpoint_error", value.Error)
		}
		response(w, 200, map[string]bool{"ok": true})
		return
	}
	if strings.HasPrefix(r.URL.Path, "/internal/jobs/") && strings.HasSuffix(r.URL.Path, "/metrics") {
		var value struct {
			Step    int                `json:"step"`
			Metrics map[string]float64 `json:"metrics"`
		}
		parts := strings.Split(r.URL.Path, "/")
		if decode(r, &value) != nil {
			response(w, 400, map[string]string{"error": "invalid_metrics"})
			return
		}
		mu.Lock()
		defer mu.Unlock()
		j := jobs[parts[3]]
		if j == nil {
			response(w, 404, map[string]string{"error": "not_found"})
			return
		}
		j.Metrics[value.Step] = value.Metrics
		saveJob(j)
		response(w, 200, map[string]bool{"ok": true})
		return
	}
	if r.URL.Path == "/api/v1/jobs" && r.Method == "POST" {
		var spec Spec
		if err := decode(r, &spec); err != nil || validate(spec) != nil {
			response(w, 400, map[string]string{"error": "invalid_job"})
			return
		}
		mu.Lock()
		defer mu.Unlock()
		for _, j := range jobs {
			if j.State == "RUNNING" || j.State == "QUEUED" {
				response(w, 409, map[string]string{"error": "busy"})
				return
			}
		}
		id := fmt.Sprintf("job-%d", time.Now().UnixNano())
		j := &Job{ID: id, State: "QUEUED", Spec: spec, Events: []map[string]any{}, Metrics: map[int]map[string]float64{}}
		jobs[id] = j
		event(j, "submitted", nil)
		go runJob(j)
		response(w, 201, j)
		return
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) < 4 || strings.Join(parts[:3], "/") != "api/v1/jobs" {
		response(w, 404, map[string]string{"error": "not_found"})
		return
	}
	if len(parts) == 5 && parts[4] == "checkpoints" && r.Method == "GET" {
		mu.Lock()
		j := jobs[parts[3]]
		mu.Unlock()
		if j == nil {
			response(w, 404, map[string]string{"error": "not_found"})
			return
		}
		var catalog struct {
			ID    string `json:"job_id"`
			Steps []int  `json:"steps"`
		}
		if err := storage(j.ID, "catalog", nil, &catalog); err != nil {
			response(w, 503, map[string]string{"error": "storage_unavailable"})
			return
		}
		response(w, 200, catalog)
		return
	}
	mu.Lock()
	defer mu.Unlock()
	j := jobs[parts[3]]
	if j == nil {
		response(w, 404, map[string]string{"error": "not_found"})
		return
	}
	if len(parts) == 4 && r.Method == "GET" {
		response(w, 200, j)
		return
	}
	if len(parts) == 5 {
		switch parts[4] {
		case "metrics":
			response(w, 200, j.Metrics)
			return
		case "events":
			response(w, 200, j.Events)
			return
		case "cancel":
			if r.Method == "POST" {
				j.Cancel = true
				saveJob(j)
				response(w, 200, map[string]bool{"accepted": true})
				return
			}
		}
	}
	response(w, 404, map[string]string{"error": "not_found"})
}
func main() {
	payload, err := os.ReadFile(getenv("IDD_TOPOLOGY_FILE", "/run/idd/topology.json"))
	if err != nil {
		log.Fatal(err)
	}
	if err = json.Unmarshal(payload, &topology); err != nil {
		log.Fatal(err)
	}
	for _, node := range topology.Nodes {
		if node.ID == os.Getenv("IDD_NODE_ID") {
			local = node
		}
	}
	if local.ID == "" || (local.Role != "controller" && local.Role != "worker") {
		log.Fatal("controller/worker node identity missing")
	}
	if local.Role == "controller" {
		paths, _ := filepath.Glob(filepath.Join(dataRoot(), "jobs", "*", "record.json"))
		for _, path := range paths {
			var saved Record
			payload, err := os.ReadFile(path)
			if err != nil || json.Unmarshal(payload, &saved) != nil || saved.Job == nil {
				continue
			}
			j := saved.Job
			j.Cancel, j.IOError = saved.Cancel, saved.IOError
			jobs[j.ID] = j
			if j.State == "RUNNING" || j.State == "QUEUED" {
				go runJob(j)
			} else {
				go releaseJob(j.ID)
			}
		}
	} else {
		// Training runs in its own process group, so the agent ends it before it exits itself.
		terminate := make(chan os.Signal, 1)
		signal.Notify(terminate, syscall.SIGTERM, syscall.SIGINT)
		go func() {
			<-terminate
			mu.Lock()
			shuttingDown = true
			mu.Unlock()
			stopTraining()
			os.Exit(0)
		}()
	}
	server := http.Server{Addr: fmt.Sprintf(":%d", local.Port), Handler: http.HandlerFunc(route), ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(server.ListenAndServe())
}
