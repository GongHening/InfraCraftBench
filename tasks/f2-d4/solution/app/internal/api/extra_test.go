// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Observer and logger are optional.
func TestNilObserverAndLogger(t *testing.T) {
	p := testParams(t)
	eng := newFakeEngine()
	t.Cleanup(eng.releaseAll)
	s := New(Config{Params: p, Auth: testTenants(t), Tok: &fakeTok{}, Engine: eng})
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	cli := &http.Client{Transport: signer{&http.Transport{}}}
	t.Cleanup(cli.CloseIdleConnections)
	for _, body := range []string{userBody("Hi", ""), userBody("Hi", `"stream":true`), userBody("Hi", `"max_tokens":0`), `nope`} {
		resp, err := cli.Post(ts.URL+chatPath, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 200 && resp.StatusCode != 400 {
			t.Errorf("%q: status %d", body, resp.StatusCode)
		}
	}
}

func TestNewRequiresItsParts(t *testing.T) {
	p := testParams(t)
	for name, cfg := range map[string]Config{
		"no params":     {Auth: testTenants(t), Tok: &fakeTok{}, Engine: newFakeEngine()},
		"no authorizer": {Params: p, Tok: &fakeTok{}, Engine: newFakeEngine()},
		"no tokenizer":  {Params: p, Auth: testTenants(t), Engine: newFakeEngine()},
		"no engine":     {Params: p, Auth: testTenants(t), Tok: &fakeTok{}},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: New did not panic", name)
				}
			}()
			New(cfg)
		}()
	}
}

// Requests of one connection one after the other, as the grader's clients do: a stream, a non-streaming answer, an error. The
// connection stays open after each of them (HTTP/1.1 persistent connections; the end of a stream is the last chunk).
func TestKeepAlive(t *testing.T) {
	h := newHarness(t)
	h.eng.set(func(e *fakeEngine) { e.script = say("stop", "a", "b") })
	c := h.dial()
	for i, tc := range []struct {
		body   string
		status int
		stream bool
	}{
		{userBody("Hi", `"max_tokens":5,"stream":true,"stream_options":{"include_usage":true}`), 200, true},
		{userBody("Hi", `"max_tokens":5`), 200, false},
		{userBody("Hi", `"max_tokens":0`), 400, false},
		{userBody("Hi", `"max_tokens":5,"stream":true`), 200, true},
		{`{"model":"x","messages":[{"role":"user","content":"Hi"}]}`, 404, false},
		{userBody("Hi", `"max_tokens":5`), 200, false},
	} {
		c.send(request(chatPath, []string{"X-IDD-Request-Id: ka-" + strconv.Itoa(i)}, tc.body))
		resp, b := c.response(5 * time.Second)
		if resp.StatusCode != tc.status {
			t.Fatalf("request %d: status %d, want %d (%.100s)", i, resp.StatusCode, tc.status, b)
		}
		if resp.Close {
			t.Errorf("request %d: the server closes the connection after the response", i)
		}
		if tc.stream {
			events := sseEvents(t, b)
			if events[len(events)-1] != "[DONE]" {
				t.Errorf("request %d: the stream does not end with [DONE]", i)
			}
		}
	}
}

// 4096 token events, the most a request can ask for, in a stream and in one body; a client that starts reading late.
func TestLongAnswers(t *testing.T) {
	h := newHarness(t)
	texts := make([]string, 4096)
	for i := range texts {
		texts[i] = "w" + strconv.Itoa(i) + " "
	}
	h.eng.set(func(e *fakeEngine) { e.script = say("length", texts...) })

	c := h.dial()
	c.send(request(chatPath, []string{"X-IDD-Request-Id: long-1"}, userBody("Hi", `"max_tokens":4096,"stream":true,"stream_options":{"include_usage":true}`)))
	time.Sleep(150 * time.Millisecond) // the server writes into a connection that nobody reads yet
	resp, b := c.response(30 * time.Second)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	events := sseEvents(t, b)
	if len(events) != 4096+4 {
		t.Fatalf("%d events, want %d", len(events), 4096+4)
	}
	var got strings.Builder
	for i := 1; i <= 4096; i++ {
		var ev struct {
			Choices []struct{ Delta struct{ Content string } }
		}
		if err := json.Unmarshal([]byte(events[i]), &ev); err != nil {
			t.Fatal(err)
		}
		got.WriteString(ev.Choices[0].Delta.Content)
	}
	if got.String() != strings.Join(texts, "") {
		t.Errorf("the concatenated text differs")
	}

	r := h.post(userBody("Hi", `"max_tokens":4096`))
	var body struct {
		Choices []struct{ Message struct{ Content string } }
		Usage   map[string]int
	}
	if err := json.Unmarshal(r.body, &body); err != nil || body.Choices[0].Message.Content != strings.Join(texts, "") || body.Usage["completion_tokens"] != 4096 {
		t.Errorf("non-streaming: %v, completion_tokens %d", err, body.Usage["completion_tokens"])
	}
}

// The text events of a request whose stop string was completed: the finish reason and the usage that the engine's last event
// asks for. (The engine decides; the API writes what it is told.)
func TestFinishReasonsAreTheEngines(t *testing.T) {
	for _, finish := range []string{"stop", "length"} {
		h := newHarness(t)
		h.eng.set(func(e *fakeEngine) { e.script = say(finish, "a", "b") })
		r := h.post(userBody("Hi", `"max_tokens":5`))
		var body struct {
			Choices []struct {
				Finish string `json:"finish_reason"`
			}
		}
		_ = json.Unmarshal(r.body, &body)
		if body.Choices[0].Finish != finish {
			t.Errorf("non-streaming finish_reason %q, want %q", body.Choices[0].Finish, finish)
		}
		r = h.post(userBody("Hi", `"max_tokens":5,"stream":true`))
		events := sseEvents(t, r.body)
		if !strings.Contains(events[len(events)-2], `"finish_reason":"`+finish+`"`) {
			t.Errorf("streaming finish event %q, want %q", events[len(events)-2], finish)
		}
	}
}

// What the engine gets for the context check: the tokenizer's prompt, not the messages.
func TestPromptIsWhatTheTokenizerSays(t *testing.T) {
	h := newHarness(t)
	h.tok.fixedLen = 100
	r := h.post(userBody("Hi", `"max_tokens":5`))
	if r.status != 200 {
		t.Fatal(r.status)
	}
	if got := len(h.eng.job(0).Job.Prompt); got != 100 {
		t.Errorf("prompt of %d tokens", got)
	}
	var body struct{ Usage map[string]int }
	_ = json.Unmarshal(r.body, &body)
	if body.Usage["prompt_tokens"] != 100 || body.Usage["total_tokens"] != 101 {
		t.Errorf("usage %v", body.Usage)
	}
}

// brokenWriter is a ResponseWriter whose connection breaks: the flush number failAt and every later one fail.
type brokenWriter struct {
	hdr     http.Header
	status  int
	flushes int
	failAt  int
}

func (b *brokenWriter) Header() http.Header         { return b.hdr }
func (b *brokenWriter) WriteHeader(code int)        { b.status = code }
func (b *brokenWriter) Write(p []byte) (int, error) { return len(p), nil }
func (b *brokenWriter) FlushError() error {
	b.flushes++
	if b.flushes >= b.failAt {
		return errors.New("write: broken pipe")
	}
	return nil
}

// A write that fails ends the handler, whether or not the context of the request has been cancelled yet: the job is cancelled and the
// handler does not wait for events that nobody can receive.
func TestWriteErrorEndsTheStream(t *testing.T) {
	h := newHarness(t)
	h.eng.set(func(e *fakeEngine) {
		e.script = func(j *fakeJob) {
			for i := 1; i <= 3; i++ {
				if !j.emit(tokenEvent(i, "t")) {
					return
				}
				if !j.sleep(20 * time.Millisecond) {
					return
				}
			}
			j.wait(nil) // the job goes on until it is cancelled
		}
	})
	req := httptest.NewRequest(http.MethodPost, chatPath, strings.NewReader(userBody("Hi", `"max_tokens":50,"stream":true`)))
	req.Header.Set(h.p.Headers.RequestID, "broken-1")
	req.Header.Set("Authorization", "Bearer "+activeKey)
	w := &brokenWriter{hdr: http.Header{}, failAt: 2} // the first flush works, the second one fails
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.srv.Handler().ServeHTTP(w, req)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the handler kept waiting for events after a write had failed")
	}
	waitFor(t, "the Cancel", 5*time.Second, func() bool { n, _ := h.eng.job(0).cancelInfo(); return n > 0 })
	if w.status != 200 || h.srv.InFlight() != 0 {
		t.Errorf("status %d, in flight %d", w.status, h.srv.InFlight())
	}
}

// Bodies of the largest size that are built to be slow for a parser: none takes long, and each is accepted or refused as it should be.
func TestParseChatAdversarialBodies(t *testing.T) {
	p := testParams(t)
	size := 4 << 20 // the largest body the server reads
	if testing.Short() {
		size = 1 << 20
	}
	pre := `{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}],`
	for _, c := range []struct {
		name string
		body string
		ok   bool
	}{
		{"open brackets", strings.Repeat("[", size), false},
		{"open braces", strings.Repeat(`{"a":`, size/5), false},
		{"nesting at the limit of encoding/json in an unknown member", pre + `"x":` + strings.Repeat("[", 9990) + strings.Repeat("]", 9990) + `}`, true},
		{"nesting beyond the limit", pre + `"x":` + strings.Repeat("[", 10010) + strings.Repeat("]", 10010) + `}`, false},
		{"a number of a million digits", pre + `"seed":` + strings.Repeat("9", 1<<20) + `}`, false},
		{"a temperature of a million digits", pre + `"temperature":0.` + strings.Repeat("0", 1<<20) + `1}`, true},
		{"an exponent of a million digits", pre + `"temperature":1e` + strings.Repeat("9", 1<<20) + `}`, false},
		{"a million empty messages", `{"model":"sim-7b-v1","messages":[` + strings.Repeat(`{},`, size/3) + `{}]}`, false},
		{"a million stop strings", pre + `"stop":[` + strings.Repeat(`"a",`, size/4) + `"a"]}`, false},
		{"a million members", `{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}]` + strings.Repeat(`,"k":1`, size/6) + `}`, true},
		{"one member repeated a million times", `{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}]` + strings.Repeat(`,"max_tokens":5`, size/15) + `}`, true},
		{"a long content of escapes", `{"model":"sim-7b-v1","messages":[{"role":"user","content":"` + strings.Repeat(`\n\ud83d\ude00\u00e9`, size/20) + `"}]}`, true},
		{"a long stop string", pre + `"stop":"` + strings.Repeat("a", size) + `"}`, false},
		{"lone surrogates in a long content", `{"model":"sim-7b-v1","messages":[{"role":"user","content":"` + strings.Repeat(`\ud800`, size/6) + `"}]}`, true},
	} {
		start := time.Now()
		_, e := parseChat(p, []byte(c.body))
		d := time.Since(start)
		if (e == nil) != c.ok {
			t.Errorf("%s: error %v, accepted %v, want accepted %v", c.name, e, e == nil, c.ok)
		}
		if d > 20*time.Second { // about 0.5 s without the race detector, ten times that with it: this only catches a quadratic parser
			t.Errorf("%s: %v", c.name, d)
		}
		t.Logf("%-62s %v", c.name, d.Round(time.Millisecond))
	}
}
