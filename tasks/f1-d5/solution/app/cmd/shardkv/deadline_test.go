// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/rpc"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kvref/internal/proto"
)

func deadlineRequest(body string) *httptest.ResponseRecorder {
	// No placement or storage is configured. A rejected admission must
	// finish without even trying to route the write.
	s := &Service{schema: &proto.Schema{KeyMax: 1024, ValueMax: 1048576}}
	mux := http.NewServeMux()
	s.registerDataAdmin(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/admin/v1/put-before", strings.NewReader(body)))
	return response
}

func TestDeadlineAdmission(t *testing.T) {
	path := filepath.Join(t.TempDir(), "offset")
	t.Setenv("F1D5_WALL_SOURCE", path)
	const body = `{"key_b64":"aw==","value_b64":"","deadline_ns":"0"}`
	for _, offset := range []int64{0, 180000000, -180000000, 0} {
		if err := os.WriteFile(path, []byte(fmt.Sprint(offset)), 0600); err != nil {
			t.Fatal(err)
		}
		before := time.Now().UnixNano()
		result := deadlineRequest(body)
		after := time.Now().UnixNano()
		var reply struct {
			Status  string `json:"status"`
			Version string `json:"version"`
			Wall    int64  `json:"wall_ns,string"`
			Mono    int64  `json:"monotonic_ns,string"`
			PID     int    `json:"pid"`
		}
		if result.Code != 200 || json.Unmarshal(result.Body.Bytes(), &reply) != nil ||
			reply.Status != "EXPIRED" || reply.Version != "0" || reply.PID != os.Getpid() ||
			reply.Wall-offset < before || reply.Wall-offset > after || reply.Mono < 0 {
			t.Fatalf("offset %d: %d %s", offset, result.Code, result.Body)
		}
	}
	for _, malformed := range []string{"+1", "-0", "00", "100\n", "-200000001", "200000001"} {
		if err := os.WriteFile(path, []byte(malformed), 0600); err != nil {
			t.Fatal(err)
		}
		if reply := deadlineRequest(body); reply.Code != 503 || !strings.Contains(reply.Body.String(), "UNAVAILABLE") {
			t.Fatalf("silently accepted invalid source %q", malformed)
		}
	}
}

func TestDeadlineValidation(t *testing.T) {
	for _, body := range []string{
		`{}`,
		`{"KEY_B64":"aw==","value_b64":"dg==","deadline_ns":"0"}`,
		`{"key_b64":"aw==","Value_b64":"dg==","deadline_ns":"0"}`,
		`{"key_b64":"aw==","value_b64":"dg==","Deadline_ns":"0"}`,
		`{"key_b64":"aw==","value_b64":null,"deadline_ns":"0"}`,
		`{"key_b64":"aw==","value_b64":"dg==","deadline_ns":"0","deadline_ns":"0"}`,
		`{"key_b64":"aw==","value_b64":"dg==","deadline_ns":"0"}{}`,
		`{"key_b64":"aw==","deadline_ns":"0"}`,
		`{"key_b64":"","value_b64":"","deadline_ns":"0"}`,
		`{"key_b64":"aw==","value_b64":"yx","deadline_ns":"0"}`,
		`{"key_b64":"ax==","value_b64":"","deadline_ns":"0"}`,
		`{"key_b64":"aw==","value_b64":"dg==","deadline_ns":0}`,
		`{"key_b64":"aw==","value_b64":"dg==","deadline_ns":"00"}`,
		`{"key_b64":"aw==","value_b64":"dg==","deadline_ns":"18446744073709551616"}`,
		`{"key_b64":"aw==","value_b64":"dg==","deadline_ns":"0","pid":5}`,
	} {
		result := deadlineRequest(body)
		if result.Code != 400 || !strings.Contains(result.Body.String(), "BAD_REQUEST") {
			t.Fatalf("%s: %d %s", body, result.Code, result.Body)
		}
	}
}

func TestDeadlineUnsubmittedAndUnconfirmed(t *testing.T) {
	t.Setenv("F1D5_WALL_SOURCE", "")
	const body = `{"key_b64":"aw==","value_b64":"","deadline_ns":"18446744073709551615"}`
	if r := deadlineRequest(body); r.Code != 503 || !strings.Contains(r.Body.String(), "UNAVAILABLE") {
		t.Fatalf("no route: %d %s", r.Code, r.Body)
	}

	// The remote endpoint consumes request bytes, then drops the connection
	// without a reply. The router cannot know whether the write took effect.
	in, out := net.Pipe()
	client := rpc.NewClient(in)
	defer client.Close()
	go func() {
		defer out.Close()
		buf := make([]byte, 8192)
		_, _ = out.Read(buf)
	}()
	s := &Service{schema: &proto.Schema{KeyMax: 1024, ValueMax: 1048576}, hosts: map[string]Host{"n2": {ID: "n2"}}}
	s.table.Store(&Table{QuotaReady: true, Shards: []Shard{{ID: "s1", Leader: "n2", Replicas: []string{"n2"}}}})
	s.peers.Store("n2", client)
	r := httptest.NewRecorder()
	s.putBefore(r, httptest.NewRequest(http.MethodPost, "/admin/v1/put-before", strings.NewReader(body)))
	if r.Code != 504 || !strings.Contains(r.Body.String(), "TIMEOUT") {
		t.Fatalf("lost response: %d %s", r.Code, r.Body)
	}
}
