// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"net/http"
	"testing"

	"fennel/gateway/internal/config"
)

func testServer() *Server {
	cfg := config.Config{Release: "sim-7b-v1", Alias: "sim-7b", MaxBodyBytes: 4 << 20, MaxContext: 8192,
		Tenants: []config.Tenant{{ID: "acme", APIKey: "k"}}}
	return New(cfg, nil, nil, nil, nil, nil)
}

func TestParseChatDefaults(t *testing.T) {
	s := testServer()
	cr, err := s.parseChat([]byte(`{"model":"sim-7b","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatalf("unexpected error %+v", err)
	}
	if cr.engineReq.Model != "sim-7b-v1" || cr.engineReq.MaxTokens != 256 || cr.engineReq.Temperature != 1.0 || cr.engineReq.TopP != 1.0 {
		t.Fatalf("defaults not applied: %+v", cr.engineReq)
	}
	if cr.engineReq.Seed != nil || cr.stream {
		t.Fatalf("unexpected seed or stream")
	}
}

func TestParseChatExactSeed(t *testing.T) {
	s := testServer()
	cr, err := s.parseChat([]byte(`{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}],"seed":-9223372036854775808,"temperature":0}`))
	if err != nil {
		t.Fatalf("unexpected error %+v", err)
	}
	if cr.engineReq.Seed == nil || *cr.engineReq.Seed != "-9223372036854775808" || cr.engineReq.Temperature != 0 {
		t.Fatalf("seed or temperature changed: %+v", cr.engineReq)
	}
}

func TestParseChatErrors(t *testing.T) {
	s := testServer()
	cases := map[string]struct {
		body   string
		status int
		code   string
	}{
		"not json":     {`{"model":`, http.StatusBadRequest, "invalid_json"},
		"array":        {`[]`, http.StatusBadRequest, "invalid_json"},
		"model":        {`{"model":"sim-9b","messages":[{"role":"user","content":"x"}]}`, http.StatusNotFound, "model_not_found"},
		"no messages":  {`{"model":"sim-7b-v1","messages":[]}`, http.StatusBadRequest, "invalid_messages"},
		"role":         {`{"model":"sim-7b-v1","messages":[{"role":"tool","content":"x"}]}`, http.StatusBadRequest, "invalid_messages"},
		"temperature":  {`{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}],"temperature":3}`, http.StatusBadRequest, "invalid_parameter"},
		"max tokens":   {`{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}],"max_tokens":0}`, http.StatusBadRequest, "invalid_parameter"},
		"string count": {`{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}],"max_tokens":"5"}`, http.StatusBadRequest, "invalid_parameter"},
		"stops":        {`{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}],"stop":["a","b","c","d","e"]}`, http.StatusBadRequest, "invalid_parameter"},
		"seed float":   {`{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}],"seed":1.5}`, http.StatusBadRequest, "invalid_parameter"},
		"seed range":   {`{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}],"seed":9223372036854775808}`, http.StatusBadRequest, "invalid_parameter"},
	}
	for name, c := range cases {
		_, err := s.parseChat([]byte(c.body))
		if err == nil || err.status != c.status || err.code != c.code {
			t.Errorf("%s: got %+v, want %d %s", name, err, c.status, c.code)
		}
	}
}

func TestRequestIDPattern(t *testing.T) {
	for _, ok := range []string{"abc", "s11-41101-disagg-00001", "a:b/c@d=e+f-g.h"} {
		if !requestIDPattern.MatchString(ok) {
			t.Errorf("%q should be valid", ok)
		}
	}
	for _, bad := range []string{"", "has space", "x\n"} {
		if requestIDPattern.MatchString(bad) {
			t.Errorf("%q should be invalid", bad)
		}
	}
}
