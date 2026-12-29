// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestParseChatAcceptsV1Requests(t *testing.T) {
	body := `{"model":"sim-7b-v1","messages":[{"role":"user","content":"hi"}],"max_tokens":16,"seed":-9223372036854775808,"stream":true,"stream_options":{"include_usage":true}}`
	parsed, problem := parseChat([]byte(body))
	if problem != "" {
		t.Fatalf("valid request rejected: %s", problem)
	}
	if parsed.seed != -9223372036854775808 || parsed.maxTokens != 16 {
		t.Fatalf("seed or max_tokens changed: %d %d", parsed.seed, parsed.maxTokens)
	}
}

func TestParseChatRejectsInvalidRequests(t *testing.T) {
	cases := []string{
		`{"model":"sim-7b-v1","messages":[]}`,
		`{"model":"sim-7b-v1","messages":[{"role":"robot","content":"x"}]}`,
		`{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}],"max_tokens":0}`,
		`{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}],"logprobs":true}`,
		`{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}],"seed":1.5}`,
	}
	for _, body := range cases {
		if _, problem := parseChat([]byte(body)); problem == "" {
			t.Errorf("accepted invalid request %s", body)
		}
	}
}

func TestAuthenticate(t *testing.T) {
	server := &Server{keys: indexTenants([]Tenant{{ID: "acme", APIKey: "sk-acme"}})}
	request := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader("{}"))
	request.Header.Set("Authorization", "Bearer sk-acme")
	if tenant, ok := server.authenticate(request); !ok || tenant.ID != "acme" {
		t.Fatal("known key rejected")
	}
	request.Header.Set("Authorization", "Bearer other")
	if _, ok := server.authenticate(request); ok {
		t.Fatal("unknown key accepted")
	}
}

func TestAdapterNames(t *testing.T) {
	for _, name := range []string{"summarizer", "sql-helper", "tone-formal"} {
		if !adapterName.MatchString(name) {
			t.Errorf("legacy adapter %q rejected", name)
		}
	}
	if adapterName.MatchString("bad name") {
		t.Error("whitespace accepted")
	}
}
