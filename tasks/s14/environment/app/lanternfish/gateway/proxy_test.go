// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import "testing"

func TestParseChatDefaultsAndSeed(t *testing.T) {
	req, err := parseChat([]byte(`{"model":"sim-7b","messages":[{"role":"user","content":"hi"}],"seed":-9223372036854775808,"stream":true,"stream_options":{"include_usage":true}}`))
	if err != nil {
		t.Fatal(err)
	}
	if req.MaxTokens != 64 || req.Temperature != 1 || req.TopP != 1 {
		t.Fatalf("defaults: %+v", req)
	}
	if req.Seed != "-9223372036854775808" || !req.Stream || !req.IncludeUsage {
		t.Fatalf("seed/stream: %+v", req)
	}
}

func TestParseChatRejects(t *testing.T) {
	bad := []string{
		`[]`,
		`{"messages":[]}`,
		`{"messages":[{"role":"tool","content":"x"}]}`,
		`{"messages":[{"role":"user","content":"x"}],"max_tokens":0}`,
		`{"messages":[{"role":"user","content":"x"}],"seed":9223372036854775808}`,
		`{"messages":[{"role":"user","content":"x"}],"logprobs":true}`,
		`{"messages":[{"role":"user","content":"x"}],"lf_prompt_ref":"Bad Id"}`,
	}
	for _, body := range bad {
		if _, err := parseChat([]byte(body)); err == nil {
			t.Errorf("accepted %s", body)
		}
	}
}

func TestRequestIDs(t *testing.T) {
	if !validRequestID("lf-0a:b_c.d") || validRequestID("") || validRequestID("a b") {
		t.Fatal("request id grammar")
	}
	if id := newRequestID(); len(id) != 35 || !validRequestID(id) {
		t.Fatalf("generated id %q", id)
	}
}

func TestPromptIDs(t *testing.T) {
	if !validPromptID("support-faq") || validPromptID("-x") || validPromptID("Upper") {
		t.Fatal("prompt id grammar")
	}
}
