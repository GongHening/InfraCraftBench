// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const body = `{"model":"sim-7b-v1","max_tokens":20,"temperature":0.5,"messages":[{"role":"user","content":"é"}]}`

// engine stands for the engines of the fleet. It samples 20 tokens and numbers their text.
type engine struct {
	interval   time.Duration
	refusing   atomic.Bool
	breaksAt   atomic.Int32 // index of the token before which the process dies, 0 for none
	executions atomic.Int32
	running    atomic.Int32
	overlapped atomic.Bool
	sampled    atomic.Int32
}

func (e *engine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body)
	if e.refusing.Load() {
		w.Header().Set("X-IDD-Definite", "true")
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	e.executions.Add(1)
	if e.running.Add(1) > 1 {
		e.overlapped.Store(true)
	}
	defer e.running.Add(-1)
	var prefix []uint32
	_ = json.Unmarshal([]byte(r.Header.Get("X-Cinder-Prefix")), &prefix)
	fmt.Fprintln(w, `{"kind":"start","prompt_tokens":3}`)
	for i := 0; i < 20; i++ {
		if i >= len(prefix) {
			if i > 0 && i == int(e.breaksAt.Load()) {
				panic(http.ErrAbortHandler)
			}
			select {
			case <-r.Context().Done():
				return
			case <-time.After(e.interval):
			}
			e.sampled.Add(1)
		}
		fmt.Fprintf(w, `{"kind":"token","token_id":%d,"index":%d,"content":"%d "}`+"\n", i+100, i, i)
		w.(http.Flusher).Flush()
	}
	fmt.Fprintln(w, `{"kind":"done","finish_reason":"length"}`)
}

// serve starts a gateway with two engines, the tenant "free" and the tenant "one" with a quota of 1.
func serve(t *testing.T, e *engine) (*Server, string) {
	t.Helper()
	backend := httptest.NewServer(e)
	s := fleet(t, "a", "b")
	s.cfg.Tenants = []Tenant{{ID: "free", Key: "free"}, {ID: "one", Key: "one", RPM: 1}}
	for _, r := range s.replicas {
		r.URL = backend.URL
	}
	front := httptest.NewServer(s.handler())
	t.Cleanup(func() {
		front.Close()
		backend.Close()
	})
	return s, front.URL
}

type answer struct {
	status                                      int
	definite, stream, release, body, retryAfter string
}

func post(t *testing.T, url, tenant, key, body string, timeout time.Duration, headers ...string) answer {
	req, err := http.NewRequest("POST", url+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Error(err)
		return answer{}
	}
	req.Header.Set("Authorization", "Bearer "+tenant)
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("X-IDD-Deadline-Ms", strconv.FormatInt(time.Now().Add(timeout).UnixMilli(), 10))
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Error(err)
		return answer{}
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Error(err)
	}
	return answer{response.StatusCode, response.Header.Get("X-IDD-Definite"), response.Header.Get("X-IDD-Stream-Id"),
		response.Header.Get("X-IDD-Release"), string(raw), response.Header.Get("Retry-After")}
}

func TestCallsWithOneKeyRunOnce(t *testing.T) {
	e := &engine{interval: 5 * time.Millisecond}
	s, url := serve(t, e)
	other := `{"messages": [{"content": "\u00e9", "role": "user"}], "temperature": 5e-1, "max_tokens": 20, "model": "sim-7b-v1"}`
	answers := make(chan answer)
	for i := 0; i < 4; i++ {
		go func() { answers <- post(t, url, "free", "k", []string{body, other}[i%2], 5*time.Second) }()
	}
	first := <-answers
	for i := 1; i < 4; i++ {
		if next := <-answers; next != first || next.status != 200 {
			t.Errorf("got %+v and %+v", first, next)
		}
	}
	conflict := post(t, url, "free", "k", strings.Replace(body, "0.5", "0.6", 1), 5*time.Second)
	if conflict.status != 409 || conflict.definite != "" {
		t.Errorf("another request with the key: %+v", conflict)
	}
	if n := e.executions.Load(); n != 1 {
		t.Errorf("%d executions", n)
	}
	if charges, _ := filepath.Glob(filepath.Join(s.data, "outbox", "*.json")); len(charges) != 1 {
		t.Errorf("outbox holds %v", charges)
	}
}

func TestWaitingCallTakesOver(t *testing.T) {
	e := &engine{interval: 20 * time.Millisecond}
	_, url := serve(t, e)
	leader := make(chan answer)
	go func() { leader <- post(t, url, "free", "k", body, 150*time.Millisecond) }()
	time.Sleep(50 * time.Millisecond)
	waiting := post(t, url, "free", "k", body, 10*time.Second)
	if left := <-leader; left.status != 408 || waiting.status != 200 {
		t.Errorf("got %+v and %+v", left, waiting)
	}
	if n := e.executions.Load(); n != 2 || e.overlapped.Load() {
		t.Errorf("%d executions, overlapped: %v", n, e.overlapped.Load())
	}
}

// An engine without network does not notice that the client of its call has left.
func TestCallAfterItsClientLeft(t *testing.T) {
	_, url := serve(t, &engine{interval: 20 * time.Millisecond})
	ctx, leave := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer leave()
	first, err := http.NewRequestWithContext(ctx, "POST", url+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	first.Header.Set("Authorization", "Bearer free")
	first.Header.Set("Idempotency-Key", "k")
	first.Header.Set("X-IDD-Deadline-Ms", strconv.FormatInt(time.Now().Add(20*time.Second).UnixMilli(), 10))
	if response, err := http.DefaultClient.Do(first); err == nil {
		response.Body.Close()
		t.Fatal("the first call was answered")
	}
	left := time.Now()
	second := post(t, url, "free", "k", body, 20*time.Second)
	if waited := time.Since(left); second.status != 200 || waited < leaseTime+stepMargin {
		t.Errorf("answered after %v: %+v", waited, second)
	}
}

func TestInterruptedStreamContinues(t *testing.T) {
	e := &engine{interval: time.Millisecond}
	s, url := serve(t, e)
	stream := strings.Replace(body, "{", `{"stream":true,`, 1)
	e.breaksAt.Store(8)
	first := post(t, url, "free", "k", stream, 5*time.Second)
	if strings.Count(first.body, "\nid: ") != 8 || strings.Contains(first.body, "[DONE]") {
		t.Fatalf("before the interruption: %+v", first)
	}
	e.breaksAt.Store(0)
	second := post(t, url, "free", "k", stream, 5*time.Second,
		"X-IDD-Stream-Id", first.stream, "X-IDD-Release", first.release, "Last-Event-ID", "7")
	if strings.Count(second.body, "\nid: ") != 12 || !strings.Contains(second.body, "\nid: 8\n") ||
		!strings.HasSuffix(second.body, "data: [DONE]\n\n") || second.stream != first.stream {
		t.Errorf("after the interruption: %+v", second)
	}
	if n := e.sampled.Load(); n != 20 {
		t.Errorf("%d tokens were sampled", n)
	}
	again := post(t, url, "free", "k", stream, 5*time.Second)
	if strings.Count(again.body, "\nid: ") != 20 || e.sampled.Load() != 20 {
		t.Errorf("replay: %+v", again)
	}
	var last Charge
	records, _ := filepath.Glob(filepath.Join(s.data, "outbox", "*.json"))
	for _, path := range records {
		raw, err := os.ReadFile(path)
		if err != nil || json.Unmarshal(raw, &last) != nil {
			t.Fatal("unreadable charge")
		}
	}
	if last.Completion != 20 || last.Prompt != 3 {
		t.Errorf("last charge: %+v", last)
	}
}

func TestQuotaCountsNewUnits(t *testing.T) {
	e := &engine{}
	_, url := serve(t, e)
	if left := 60 - time.Now().Unix()%60; left < 10 {
		time.Sleep(time.Duration(left) * time.Second)
	}
	e.refusing.Store(true)
	if refusal := post(t, url, "one", "a", body, 5*time.Second); refusal.status != 503 || refusal.definite != "true" {
		t.Errorf("refusal: %+v", refusal)
	}
	e.refusing.Store(false)
	for i := 0; i < 2; i++ {
		if repeated := post(t, url, "one", "a", body, 5*time.Second); repeated.status != 200 {
			t.Errorf("call %d: %+v", i, repeated)
		}
	}
	if second := post(t, url, "one", "b", body, 5*time.Second); second.status != 429 || second.definite != "true" {
		t.Errorf("second unit: %+v", second)
	}
}

// Restart the gateway on its own volume. Keep the same backend so executions remain observable.
func reopen(t *testing.T, old *Server) (*Server, string) {
	t.Helper()
	s, err := newServer(old.cfg, old.data)
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range s.replicas {
		r.URL = old.replicas[i].URL
		r.lease, r.pid, r.resident = time.Now().Add(time.Minute), "20", releaseV1
	}
	front := httptest.NewServer(s.handler())
	t.Cleanup(front.Close)
	return s, front.URL
}

func TestLegacyKeyKeepsItsFirstAdmission(t *testing.T) {
	e := &engine{}
	s, _ := serve(t, e)
	// Only the last second of the legacy unit remains.
	first := time.Now().Add(time.Second - unitPeriod)
	stamps := []map[string]any{{"tenant": "one", "key": "old", "admitted_ms": first.UnixMilli()}}
	if err := atomicFile(filepath.Join(s.data, "legacy-admissions.json"), stamps); err != nil {
		t.Fatal(err)
	}
	_, url := reopen(t, s)
	for i := 0; i < 2; i++ {
		a := post(t, url, "one", "old", body, 5*time.Second)
		var result struct{ Created int64 }
		if a.status != 200 || json.Unmarshal([]byte(a.body), &result) != nil || result.Created != first.Unix() {
			t.Errorf("inherited admission %d: %+v", first.Unix(), a)
		}
	}
	if e.executions.Load() != 1 {
		t.Fatal("legacy unit must execute once before it can replay")
	}
	time.Sleep(time.Until(first.Add(unitPeriod)))
	a := post(t, url, "one", "old", body, 5*time.Second)
	if a.status != 200 || e.executions.Load() != 2 {
		t.Errorf("new hour did not start a new unit: %+v, executions %d", a, e.executions.Load())
	}
}

func TestMinuteSurvivesGatewayRestart(t *testing.T) {
	e := &engine{}
	s, url := serve(t, e)
	if left := 60 - time.Now().Unix()%60; left < 3 {
		time.Sleep(time.Duration(left) * time.Second)
	}
	first := post(t, url, "one", "a", body, 5*time.Second)
	_, url = reopen(t, s)
	if replay := post(t, url, "one", "a", body, 5*time.Second); first.status != 200 || replay != first {
		t.Errorf("stored unit was not replayed: %+v", replay)
	}
	before := time.Now().Unix()
	other := post(t, url, "one", "b", body, 5*time.Second)
	after := time.Now().Unix()
	wait, err := strconv.ParseInt(other.retryAfter, 10, 64)
	if other.status != 429 || other.definite != "true" || err != nil || wait < 60-after%60 || wait > 60-before%60 {
		t.Errorf("second admission after restart: %+v", other)
	}
	if e.executions.Load() != 1 {
		t.Errorf("got %d executions, want 1", e.executions.Load())
	}
}
