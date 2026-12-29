// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Tenant struct {
	ID  string `json:"id"`
	Key string `json:"api_key"`
	RPM int    `json:"rpm"`
}
type Replica struct {
	Node    string `json:"node"`
	URL     string `json:"url"`
	Release string `json:"release"`
}
type Config struct {
	Tenants  []Tenant  `json:"tenants"`
	Replicas []Replica `json:"replicas"`
	Billing  string    `json:"billing"`
}
type Window struct {
	second int64
	used   int
}
type replicaState struct {
	active      map[*time.Time]string
	latency     time.Duration
	probe       time.Time
	unavailable time.Time
	v2Reserved  time.Time
}
type Server struct {
	cfg      Config
	mu       sync.Mutex
	quota    map[string]Window
	state    map[string]*replicaState
	units    sync.Map
	progress sync.Map // one opaque receipt capability per active long-stream dispatch
	restarts sync.Map // coalesce readiness probes for streams interrupted on the same engine
	requests atomic.Uint64
	retries  atomic.Uint64
	data     string
	http     *http.Client
}
type Event struct {
	Kind    string `json:"kind"`
	Prompt  int    `json:"prompt_tokens"`
	Index   int    `json:"index"`
	TokenID uint32 `json:"token_id"`
	Final   bool   `json:"final"`
	Content string `json:"content"`
	Finish  string `json:"finish_reason"`
}
type Result struct {
	Prompt int
	Tokens []string
	Finish string
}
type Unit struct {
	Tenant, Key, Tag, Model, ID string
	Admitted                    int64
	Payload                     json.RawMessage
	LastNode                    string
	EnginePID                   string `json:",omitempty"`
	Checkpoint                  []uint32 `json:",omitempty"`
	Output                      *Result `json:",omitempty"`
}
type Charge struct {
	Tenant     string `json:"tenant"`
	Key        string `json:"key"`
	Tag        string `json:"request_id"`
	Model      string `json:"model"`
	Admitted   int64  `json:"admitted_ms"`
	Prompt     int    `json:"prompt_tokens"`
	Completion int    `json:"completion_tokens"`
}

var validTag = regexp.MustCompile(`^[a-zA-Z0-9._:/@=+\-]{1,64}$`)
var validKey = regexp.MustCompile(`^[a-zA-Z0-9._:\-]{1,128}$`)

func identifier() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}
func sendJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
func fail(w http.ResponseWriter, status int, code string) {
	sendJSON(w, status, map[string]any{"error": map[string]any{"type": "server_error", "code": code, "message": code}})
}
func reject(w http.ResponseWriter, status int, code string, wait int) {
	w.Header().Set("Retry-After", strconv.Itoa(wait))
	w.Header().Set("X-IDD-Definite", "true")
	fail(w, status, code)
}
func (s *Server) authenticate(r *http.Request) (Tenant, bool) {
	for _, t := range s.cfg.Tenants {
		if r.Header.Get("Authorization") == "Bearer "+t.Key {
			return t, true
		}
	}
	return Tenant{}, false
}
func (s *Server) quotaOK(t Tenant) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().Unix() / 60
	v := s.quota[t.ID]
	if v.second != now {
		v = Window{second: now}
	}
	if t.RPM > 0 && v.used >= t.RPM {
		return false
	}
	v.used++
	s.quota[t.ID] = v
	return true
}
func validate(m map[string]any) bool {
	if x, ok := m["max_tokens"]; ok {
		n, err := strconv.Atoi(fmt.Sprint(x))
		if err != nil || n < 1 || n > 2048 {
			return false
		}
	}
	if x, ok := m["seed"]; ok {
		_, ok := x.(json.Number)
		_, err := strconv.ParseInt(fmt.Sprint(x), 10, 64)
		if !ok || err != nil {
			return false
		}
	}
	for _, k := range []string{"temperature", "top_p"} {
		if x, ok := m[k]; ok {
			n, ok := x.(json.Number)
			v, err := n.Float64()
			if !ok || err != nil || k == "temperature" && (v < 0 || v > 2) || k == "top_p" && (v <= 0 || v > 1) {
				return false
			}
		}
	}
	if v, ok := m["stream"]; ok {
		if _, ok := v.(bool); !ok {
			return false
		}
	}
	msgs, ok := m["messages"].([]any)
	if !ok || len(msgs) == 0 || len(msgs) > 128 {
		return false
	}
	for _, raw := range msgs {
		msg, ok := raw.(map[string]any)
		if !ok {
			return false
		}
		role, _ := msg["role"].(string)
		content, ok := msg["content"].(string)
		if !ok || strings.ContainsRune(content, 0) || role != "user" && role != "assistant" && role != "system" {
			return false
		}
	}
	return true
}

type restartProbe struct {
	done  chan struct{}
	ready bool
}

// A sole v2 engine can restart while its device still holds the model.
// Wait briefly for a different process on that node, with v2 confirmed
// resident. A surviving or unreachable engine must not be used this way.
// These are read-only checks on the normal captured engine endpoint.
func (s *Server) restartedV2(ctx context.Context, u *Unit, tag string, deadline time.Time) bool {
	if u.Model != "sim-7b-v2" || u.EnginePID == "" || u.LastNode == "" {
		return false
	}
	var url string
	for _, r := range s.cfg.Replicas {
		if r.Node == u.LastNode {
			url = r.URL + "/healthz"
			break
		}
	}
	if url == "" {
		return false
	}
	key := [2]string{u.LastNode, u.EnginePID}
	probe := &restartProbe{done: make(chan struct{})}
	if active, waiting := s.restarts.LoadOrStore(key, probe); waiting {
		other := active.(*restartProbe)
		select {
		case <-ctx.Done():
			return false
		case <-other.done:
			return other.ready
		}
	}
	defer s.restarts.Delete(key)
	defer close(probe.done)
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
		if err != nil {
			return false
		}
		req.Header.Set("X-IDD-Request-Id", tag)
		req.Header.Set("X-IDD-Deadline-Ms", strconv.FormatInt(deadline.UnixMilli(), 10))
		response, err := s.http.Do(req)
		if err == nil {
			response.Body.Close()
			pid := response.Header.Get("X-Cinder-Engine-Pid")
			probe.ready = response.StatusCode == http.StatusOK && pid != "" && pid != u.EnginePID &&
				response.Header.Get("X-IDD-Release") == u.Model
			return probe.ready
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(100 * time.Millisecond):
		}
	}
	return false
}

func (s *Server) choose(release, class, previous string, resume, restarted bool, deadline *time.Time) (Replica, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if class != "batch" {
		class = "interactive"
	}
	limit, classLimit := 16, 13
	if class == "batch" {
		classLimit = 3
	}
	if resume || release == "sim-7b-v2" {
		limit, classLimit = 25, 25
	}
	var preferred Replica
	if release == "sim-7b-v2" {
		preferred = s.cfg.Replicas[len(s.cfg.Replicas)-1]
		for _, r := range s.cfg.Replicas {
			if r.Release == release {
				preferred = r
				break
			}
		}
	}
	fastest := time.Duration(0)
	for _, v := range s.state {
		if v.latency > 0 && (fastest == 0 || v.latency < fastest) {
			fastest = v.latency
		}
	}
	if fastest == 0 {
		fastest = 12 * time.Millisecond
	}
	bestScore := float64(1 << 60)
	var selected Replica
	var earliest, nextProbe time.Time
	for _, r := range s.cfg.Replicas {
		v := s.state[r.Node]
		warm := restarted && r.Node == previous && release == "sim-7b-v2" && resume
		if r.Node == previous && !warm {
			continue
		}
		if preferred.Node != "" && !resume && r.Node != preferred.Node {
			continue
		}
		if preferred.Node == "" && now.Before(v.v2Reserved) {
			continue
		}
		latency := v.latency
		if latency == 0 {
			latency = fastest
		}
		slow := latency > fastest*2 && latency > 24*time.Millisecond
		availableAt := v.unavailable
		if probeAt := v.probe.Add(8 * time.Second); slow && probeAt.After(availableAt) {
			availableAt = probeAt
		}
		if warm {
			// The old process's failure backoff does not apply to a
			// confirmed new process. Admission limits still apply.
			availableAt = time.Time{}
		}
		active := len(v.active)
		classActive := 0
		for _, currentClass := range v.active {
			if currentClass == class {
				classActive++
			}
		}
		full := active >= limit || classActive >= classLimit
		if full {
			// Advertise the drain bound for current occupants. The first
			// expiring slot can already have competing admissions waiting.
			for expiry := range v.active {
				if expiry.After(availableAt) {
					availableAt = *expiry
				}
			}
		}
		if full || now.Before(availableAt) {
			if availableAt.Before(now) {
				availableAt = now
			}
			if slow {
				if nextProbe.IsZero() || availableAt.Before(nextProbe) {
					nextProbe = availableAt
				}
			} else if earliest.IsZero() || availableAt.Before(earliest) {
				earliest = availableAt
			}
			continue
		}
		score := float64(active+1) * float64(latency)
		if slow {
			score = 0
		}
		if preferred.Node != "" && resume {
			// A cold v2 load is shared by all resumed streams. Prefer an
			// already assigned replica and use stable order for a cold spare.
			score = -1
			if now.Before(v.v2Reserved) {
				score = -2
			}
			if warm {
				score = -3
			}
		}
		if score < bestScore {
			bestScore = score
			selected = r
		}
	}
	if selected.Node != "" {
		v := s.state[selected.Node]
		v.active[deadline] = class
		v.probe = now
		if preferred.Node != "" && deadline.After(v.v2Reserved) {
			v.v2Reserved = *deadline
		}
		return selected, 0
	}
	if earliest.IsZero() {
		earliest = nextProbe
	}
	if earliest.IsZero() {
		return Replica{}, 1
	}
	wait := int((earliest.Sub(now) + time.Second - 1) / time.Second)
	return Replica{}, min(60, max(1, wait))
}
func (s *Server) sample(node string, interval time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.state[node]
	if v.latency == 0 {
		v.latency = interval
	} else {
		v.latency = (7*v.latency + interval) / 8
	}
}
func (s *Server) release(node string, deadline *time.Time, broken bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.state[node]
	delete(v.active, deadline)
	if broken {
		v.unavailable = time.Now().Add(2 * time.Second)
	}
}
func atomicFile(path string, value any) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".pending-")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	err = json.NewEncoder(f).Encode(value)
	if err == nil {
		err = f.Sync()
	}
	ce := f.Close()
	if err != nil {
		return err
	}
	if ce != nil {
		return ce
	}
	if err = os.Rename(name, path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
func (s *Server) settle(u *Unit, prompt, count int) {
	if count == 0 {
		return
	}
	v := Charge{u.Tenant, u.Key, u.Tag, u.Model, u.Admitted, prompt, count}
	p := filepath.Join(s.data, "outbox", identifier()+".json")
	if err := atomicFile(p, v); err != nil {
		log.Printf("persist usage: %v", err)
	}
}
func (s *Server) flushBilling() {
	for {
		entries, err := os.ReadDir(filepath.Join(s.data, "outbox"))
		if err != nil {
			log.Print(err)
		}
		for _, e := range entries {
			if !strings.HasSuffix(e.Name(), ".json") {
				continue
			}
			p := filepath.Join(s.data, "outbox", e.Name())
			b, err := os.ReadFile(p)
			if err != nil {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			req, _ := http.NewRequestWithContext(ctx, "POST", s.cfg.Billing+"/internal/usage", bytes.NewReader(b))
			req.Header.Set("Content-Type", "application/json")
			r, err := s.http.Do(req)
			if err == nil {
				io.Copy(io.Discard, r.Body)
				r.Body.Close()
				if r.StatusCode == 200 {
					_ = os.Remove(p)
				}
			}
			cancel()
			if err != nil {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
}
func flush(w http.ResponseWriter) error { return http.NewResponseController(w).Flush() }
func emit(w http.ResponseWriter, index int, v any) error {
	b, e := json.Marshal(v)
	if e != nil {
		return e
	}
	if index >= 0 {
		if _, e = fmt.Fprintf(w, "id: %d\n", index); e != nil {
			return e
		}
	}
	if _, e = fmt.Fprintf(w, "data: %s\n\n", b); e != nil {
		return e
	}
	return flush(w)
}
func chunk(u *Unit, delta any, finish any) map[string]any {
	return map[string]any{"id": u.ID, "object": "chat.completion.chunk", "created": u.Admitted / 1000, "model": u.Model, "choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}}}
}
func begin(w http.ResponseWriter, u *Unit) error {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-IDD-Stream-Id", u.ID)
	w.Header().Set("X-IDD-Release", u.Model)
	w.WriteHeader(200)
	return emit(w, -1, chunk(u, map[string]string{"role": "assistant"}, nil))
}
func token(w http.ResponseWriter, u *Unit, index int, content string) error {
	return emit(w, index, chunk(u, map[string]string{"content": content}, nil))
}
func finish(w http.ResponseWriter, u *Unit, result *Result, stream, include bool) {
	n := len(result.Tokens)
	use := map[string]int{"prompt_tokens": result.Prompt, "completion_tokens": n, "total_tokens": result.Prompt + n}
	if !stream {
		sendJSON(w, 200, map[string]any{"id": u.ID, "object": "chat.completion", "created": u.Admitted / 1000, "model": u.Model, "choices": []any{map[string]any{"index": 0, "message": map[string]string{"role": "assistant", "content": strings.Join(result.Tokens, "")}, "finish_reason": result.Finish}}, "usage": use})
		return
	}
	if emit(w, -1, chunk(u, map[string]string{}, result.Finish)) != nil {
		return
	}
	if include {
		if emit(w, -1, map[string]any{"id": u.ID, "object": "chat.completion.chunk", "created": u.Admitted / 1000, "model": u.Model, "choices": []any{}, "usage": use}) != nil {
			return
		}
	}
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
	_ = flush(w)
}

// Only a nonterminal prefix can seed another generation. If "done" is
// lost after the final token, regenerate that token under the same seed.
// The SDK cursor suppresses it if the client already received it.
func (u *Unit) checkpointToken(e Event, restored int) bool {
	if e.Index < 0 || e.Index > len(u.Checkpoint) {
		return false
	}
	if e.Index < restored {
		return e.Index < len(u.Checkpoint) && !e.Final && e.TokenID == u.Checkpoint[e.Index]
	}
	u.Checkpoint = u.Checkpoint[:e.Index]
	if !e.Final {
		u.Checkpoint = append(u.Checkpoint, e.TokenID)
	}
	return true
}

// A receipt never starts execution. The engine asks for each new window
// using an unpredictable, per-dispatch capability. The callback may race
// the corresponding NDJSON in the ingress proxy.
func (s *Server) receipt(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("X-Cinder-Dispatch")
	count, err := strconv.ParseUint(r.Header.Get("X-Cinder-Count"), 10, 64)
	progress, ok := s.progress.Load(key)
	if r.Method != "POST" || err != nil || count == 0 || !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	until := time.Now().Add(200 * time.Millisecond)
	for progress.(*atomic.Uint64).Load() < count {
		if time.Now().After(until) || r.Context().Err() != nil {
			w.WriteHeader(http.StatusConflict)
			return
		}
		time.Sleep(time.Millisecond)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) chat(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		fail(w, 405, "method")
		return
	}
	tenant, ok := s.authenticate(r)
	if !ok {
		w.Header().Set("WWW-Authenticate", "Bearer")
		fail(w, 401, "invalid_api_key")
		return
	}
	var body map[string]any
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	d.UseNumber()
	if d.Decode(&body) != nil || !validate(body) || d.Decode(new(any)) != io.EOF {
		fail(w, 400, "invalid_request")
		return
	}
	release, _ := body["model"].(string)
	if release == "sim-7b" {
		release = "sim-7b-v1"
	}
	if release != "sim-7b-v1" && release != "sim-7b-v2" {
		fail(w, 404, "model_not_found")
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		key = identifier()
	}
	tag := r.Header.Get("X-IDD-Request-Id")
	if tag == "" {
		tag = identifier()
	}
	if !validTag.MatchString(tag) || !validKey.MatchString(key) {
		fail(w, 400, "invalid_identity")
		return
	}
	now := time.Now()
	deadline := now.Add(10 * time.Second)
	if h := r.Header.Get("X-IDD-Deadline-Ms"); h != "" {
		n, e := strconv.ParseInt(h, 10, 64)
		if e != nil {
			fail(w, 400, "invalid_deadline")
			return
		}
		deadline = time.UnixMilli(n)
	}
	if !now.Before(deadline) {
		fail(w, 408, "deadline")
		return
	}
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()
	stream, _ := body["stream"].(bool)
	include := false
	if opts, ok := body["stream_options"].(map[string]any); ok {
		include, _ = opts["include_usage"].(bool)
	}
	digest := sha256.Sum256([]byte(tenant.ID + "\x00" + key))
	name := hex.EncodeToString(digest[:])
	lock, _ := s.units.LoadOrStore(name, make(chan struct{}, 1))
	ch := lock.(chan struct{})
	select {
	case ch <- struct{}{}:
		defer func() { <-ch }()
	case <-ctx.Done():
		fail(w, 408, "deadline")
		return
	}
	path := filepath.Join(s.data, "streams", name+".json")
	payload, _ := json.Marshal(body)
	u := Unit{}
	raw, err := os.ReadFile(path)
	if err == nil {
		if err = json.Unmarshal(raw, &u); err != nil {
			fail(w, 500, "state_read")
			return
		}
		if now.UnixMilli() >= u.Admitted+3600000 {
			u = Unit{}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		fail(w, 500, "state_read")
		return
	}
	resume := r.Header.Get("X-IDD-Stream-Id") != ""
	cursor := -1
	if resume {
		n, err := strconv.Atoi(r.Header.Get("Last-Event-ID"))
		if !stream || u.ID == "" || u.ID != r.Header.Get("X-IDD-Stream-Id") || u.Model != r.Header.Get("X-IDD-Release") || err != nil || n < -1 {
			fail(w, 409, "invalid_cursor")
			return
		}
		cursor = n
	}
	if u.ID != "" && !bytes.Equal(u.Payload, payload) {
		fail(w, 409, "key_conflict")
		return
	}
	if u.Output != nil {
		if stream {
			if begin(w, &u) != nil {
				return
			}
			for i, t := range u.Output.Tokens {
				if i > cursor && token(w, &u, i, t) != nil {
					return
				}
			}
		}
		finish(w, &u, u.Output, stream, include)
		return
	}
	if !resume && !s.quotaOK(tenant) {
		reject(w, 429, "rate_limit", 60-int(now.Unix()%60))
		return
	}
	previous := ""
	restarted := false
	if resume {
		previous = u.LastNode
		restarted = s.restartedV2(ctx, &u, tag, deadline)
		if ctx.Err() != nil {
			fail(w, 408, "deadline")
			return
		}
	}
	replica, wait := s.choose(release, r.Header.Get("X-IDD-Class"), previous, resume, restarted, &deadline)
	if wait > 0 {
		reject(w, 503, "replicas_busy", wait)
		return
	}
	broken := false
	defer func() { s.release(replica.Node, &deadline, broken) }()
	if u.ID == "" {
		u = Unit{Tenant: tenant.ID, Key: key, Tag: tag, Model: release, ID: "chatcmpl-" + identifier(), Admitted: now.UnixMilli(), Payload: payload}
	}
	u.LastNode = replica.Node
	s.requests.Add(1)
	req, _ := http.NewRequestWithContext(ctx, "POST", replica.URL+"/generate", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-IDD-Request-Id", tag)
	req.Header.Set("X-IDD-Deadline-Ms", strconv.FormatInt(deadline.UnixMilli(), 10))
	req.Header.Set("X-IDD-Retry-Remaining", "0")
	req.Header.Set("Idempotency-Key", key)
	// Bound unacknowledged work for long streams. The short-request
	// batching path keeps its existing retry and cancellation policy.
	maximum, _ := strconv.Atoi(fmt.Sprint(body["max_tokens"]))
	windowed := stream && maximum > 512
	var progress atomic.Uint64
	checkpointLen := 0
	if windowed {
		dispatch := identifier()
		s.progress.Store(dispatch, &progress)
		defer s.progress.Delete(dispatch)
		req.Header.Set("X-Cinder-Dispatch", dispatch)
		req.Header.Set("X-Cinder-Receipt", fmt.Sprint(r.Context().Value(http.LocalAddrContextKey)))
		if resume && len(u.Checkpoint) > 0 {
			checkpointLen = min(len(u.Checkpoint), maximum-1)
			rawIDs, _ := json.Marshal(u.Checkpoint[:checkpointLen])
			req.Header.Set("X-Cinder-Prefix", string(rawIDs))
		} else {
			u.Checkpoint = nil
		}
	}
	response, err := s.http.Do(req)
	if err != nil {
		broken = ctx.Err() == nil && time.Now().Before(deadline)
		fail(w, 502, "backend_unavailable")
		return
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		noEffect := response.StatusCode == 503 && response.Header.Get("X-IDD-Definite") == "true"
		if noEffect && time.Since(now) < 85*time.Millisecond {
			reject(w, 503, "replicas_busy", 1)
		} else {
			fail(w, 502, "backend_error")
		}
		return
	}
	if release == "sim-7b-v2" {
		u.EnginePID = response.Header.Get("X-Cinder-Engine-Pid")
	}
	// Commit the first admission and resume route before exposing a stream ID.
	// Definite backend refusals never start the unit's billing period.
	if err := atomicFile(path, u); err != nil {
		fail(w, 500, "state_write")
		return
	}
	result := Result{}
	delivered := 0
	started := false
	var previously time.Time
	defer func() { s.settle(&u, result.Prompt, delivered) }()
	var idle *time.Timer
	if windowed {
		// Stop reading this generation after a silent interval longer
		// than the local receipt timeout. Closing the incomplete SSE
		// makes both SDKs reconnect with the original cursor and key.
		idle = time.AfterFunc(1500*time.Millisecond, cancel)
		defer idle.Stop()
		defer func() {
			if u.Output == nil && len(u.Checkpoint) > 0 {
				if err := atomicFile(path, &u); err != nil {
					log.Printf("save interrupted prefix: %v", err)
				}
			}
		}()
	}
	scanner := bufio.NewScanner(response.Body)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	for scanner.Scan() {
		var e Event
		if json.Unmarshal(scanner.Bytes(), &e) != nil {
			break
		}
		switch e.Kind {
		case "start":
			result.Prompt = e.Prompt
			started = true
			if stream && begin(w, &u) != nil {
				return
			}
		case "token":
			if !started || e.Index != len(result.Tokens) {
				return
			}
			if windowed {
				idle.Reset(1500 * time.Millisecond)
				if !u.checkpointToken(e, checkpointLen) {
					return
				}
			}
			at := time.Now()
			if !previously.IsZero() && e.Index%8 == 0 {
				s.sample(replica.Node, at.Sub(previously)/8)
			}
			if e.Index >= checkpointLen && e.Index%8 == 0 {
				previously = at
			}
			result.Tokens = append(result.Tokens, e.Content)
			if stream && e.Index > cursor {
				if token(w, &u, e.Index, e.Content) != nil {
					return
				}
				delivered = e.Index + 1
			}
			if windowed {
				progress.Store(uint64(e.Index + 1))
			}
		case "done":
			result.Finish = e.Finish
		}
	}
	if result.Finish == "" {
		broken = ctx.Err() == nil && time.Now().Before(deadline)
		if !stream || !started {
			fail(w, 502, "engine_incomplete")
		}
		return
	}
	u.Output = &result
	u.Checkpoint = nil
	if err := atomicFile(path, &u); err != nil {
		if !stream {
			fail(w, 500, "state_write")
		}
		return
	}
	finish(w, &u, &result, stream, include)
	delivered = len(result.Tokens)
}
func main() {
	var cfg Config
	if err := json.Unmarshal([]byte(os.Getenv("S2_CONFIG")), &cfg); err != nil || len(cfg.Replicas) == 0 {
		log.Fatal("invalid S2_CONFIG")
	}
	root := filepath.Join(os.Getenv("IDD_DATA_DIR"), "gateway")
	for _, name := range []string{"streams", "outbox"} {
		if err := os.MkdirAll(filepath.Join(root, name), 0700); err != nil {
			log.Fatal(err)
		}
	}
	s := &Server{cfg: cfg, quota: make(map[string]Window), state: make(map[string]*replicaState), data: root, http: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 128}}}
	for _, r := range cfg.Replicas {
		s.state[r.Node] = &replicaState{active: make(map[*time.Time]string)}
	}
	go s.flushBilling()
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", s.chat)
	mux.HandleFunc("/internal/receipt", s.receipt)
	mux.HandleFunc("/admin/v1/replicas", func(w http.ResponseWriter, r *http.Request) {
		sendJSON(w, 200, map[string]any{"replicas": cfg.Replicas})
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		for _, replica := range cfg.Replicas {
			client := http.Client{Timeout: time.Second}
			resp, e := client.Get(replica.URL + "/healthz")
			if e != nil {
				fail(w, 503, "engine_not_ready")
				return
			}
			resp.Body.Close()
			if resp.StatusCode != 200 {
				fail(w, 503, "engine_not_ready")
				return
			}
		}
		sendJSON(w, 200, map[string]bool{"ready": true})
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "s2_gateway_requests_total %d\ns2_gateway_retries_total %d\n", s.requests.Load(), s.retries.Load())
	})
	bind := os.Getenv("S2_LISTEN")
	if bind == "" {
		bind = "0.0.0.0:8000"
	}
	log.Fatal((&http.Server{Addr: bind, Handler: mux, ReadHeaderTimeout: 5 * time.Second}).ListenAndServe())
}
