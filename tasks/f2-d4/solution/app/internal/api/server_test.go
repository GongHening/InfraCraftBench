// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"f2ref/internal/shared"
)

// ---- the response bodies of the card ----

// The stream of openai-subset.md Section 18.2 (the request of E1 with include_usage), as the card prints it.
const cardStream = `data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"content":"下淚"},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"content":""},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"content":"愕"},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"content":" wa"},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{},"finish_reason":"length"}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[],"usage":{"prompt_tokens":6,"completion_tokens":4,"total_tokens":10}}

data: [DONE]

`

// The stream of E2 (max_tokens 2: the last token event carries the U+FFFD that finish releases), Section 8.4.
const cardStreamE2 = `data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"content":"下淚"},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"content":"�"},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{},"finish_reason":"length"}]}

data: [DONE]

`

// The non-streaming response of Section 18.1.
const cardCompletion = `{"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"message":{"role":"assistant","content":" vapnyates Fragen possesses"},"logprobs":null,"finish_reason":"length"}],"usage":{"prompt_tokens":17,"completion_tokens":5,"total_tokens":22}}`

var (
	idRe      = regexp.MustCompile(`chatcmpl-[0-9a-f]{16}`)
	createdRe = regexp.MustCompile(`"created":[0-9]+`)
)

// normalize replaces the id and created of a response by those of the card, which the server chooses itself.
func normalize(s string) string {
	s = idRe.ReplaceAllString(s, "chatcmpl-5d1c0e7a9b3f4e21")
	return createdRe.ReplaceAllString(s, `"created":1792486800`)
}

func TestStreamE1(t *testing.T) {
	h := newHarness(t)
	h.eng.set(func(e *fakeEngine) { e.script = say("length", "下淚", "", "愕", " wa") })
	before := time.Now().Unix()
	r := h.post(`{"model":"sim-7b-v1","messages":[{"role":"user","content":"Hi"}],"max_tokens":4,"temperature":1.5,"seed":9,"stream":true,"stream_options":{"include_usage":true}}`)
	if r.status != 200 || r.header.Get("Content-Type") != "text/event-stream" || !r.chunks {
		t.Fatalf("status %d, Content-Type %q, chunked %v", r.status, r.header.Get("Content-Type"), r.chunks)
	}
	if got := normalize(string(r.body)); got != cardStream {
		t.Errorf("the stream differs from the card (Section 18.2):\n got %q\nwant %q", got, cardStream)
	}
	// id and created are the same in every chunk, and created is the second at which the request arrived
	ids := idRe.FindAllString(string(r.body), -1)
	if len(ids) != 7 {
		t.Fatalf("%d chunks carry an id, want 7", len(ids))
	}
	for _, id := range ids {
		if id != ids[0] {
			t.Errorf("ids differ in one response: %q %q", ids[0], id)
		}
	}
	createds := createdRe.FindAllString(string(r.body), -1)
	n, _ := strconv.ParseInt(strings.TrimPrefix(createds[0], `"created":`), 10, 64)
	if n < before || n > time.Now().Unix() {
		t.Errorf("created %d is not the time of the request (%d..)", n, before)
	}
	for _, c := range createds {
		if c != createds[0] {
			t.Errorf("created differs in one response: %q %q", createds[0], c)
		}
	}
	// the prompt that reached the engine is the template of "Hi"
	got := h.eng.job(0).Job.Prompt
	if want := []uint32{1, 5, 88, 121, 7, 6}; len(got) != 6 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] || got[3] != want[3] || got[4] != want[4] || got[5] != want[5] {
		t.Errorf("prompt %v, want %v", got, want)
	}
}

func TestStreamE2(t *testing.T) {
	h := newHarness(t)
	h.eng.set(func(e *fakeEngine) { e.script = say("length", "下淚", "\ufffd") })
	r := h.post(userBody("Hi", `"max_tokens":2,"temperature":1.5,"seed":9,"stream":true`))
	if got := normalize(string(r.body)); got != cardStreamE2 {
		t.Errorf("the stream differs from the card (E2):\n got %q\nwant %q", got, cardStreamE2)
	}
	// U+FFFD travels as its three UTF-8 bytes, not as an escape
	if !bytes.Contains(r.body, []byte("\xef\xbf\xbd")) {
		t.Error("U+FFFD is not in the stream as EF BF BD")
	}
}

func TestNonStreamingExample(t *testing.T) {
	h := newHarness(t)
	h.tok.fixedLen = 17 // the 17 prompt tokens of Section 18.1
	h.eng.set(func(e *fakeEngine) { e.script = say("length", " vap", "nya", "tes", " Fragen", " possesses") })
	r := h.post(`{"model":"sim-7b-v1","messages":[{"role":"system","content":"Answer briefly."},{"role":"user","content":"What is 2 + 2?"}],"max_tokens":5}`)
	if r.status != 200 || r.header.Get("Content-Type") != "application/json" {
		t.Fatalf("status %d, Content-Type %q", r.status, r.header.Get("Content-Type"))
	}
	if got := normalize(string(r.body)); got != cardCompletion {
		t.Errorf("the body differs from the card (Section 18.1):\n got %q\nwant %q", got, cardCompletion)
	}
	if r.chunks || r.header.Get("Content-Length") != strconv.Itoa(len(r.body)) {
		t.Errorf("framing: chunked %v, Content-Length %q for %d bytes", r.chunks, r.header.Get("Content-Length"), len(r.body))
	}
	if len(r.body) != 307 {
		t.Errorf("%d bytes, the card says Content-Length: 307", len(r.body))
	}
}

// The members of a non-streaming body, by the schema of the card.
func TestNonStreamingFields(t *testing.T) {
	h := newHarness(t)
	h.eng.set(func(e *fakeEngine) { e.script = say("stop", "a", "", "b\"\\\n<>&\u2028é😀") })
	r := h.post(userBody("Hi", `"max_tokens":3`))
	var body struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		Model   string `json:"model"`
		Choices []struct {
			Index   int `json:"index"`
			Message struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"message"`
			Logprobs     any    `json:"logprobs"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(r.body, &body); err != nil {
		t.Fatalf("not JSON: %v: %q", err, r.body)
	}
	if !strings.HasPrefix(body.ID, "chatcmpl-") || body.Object != "chat.completion" || body.Model != "sim-7b-v1" {
		t.Errorf("id %q object %q model %q", body.ID, body.Object, body.Model)
	}
	if len(body.Choices) != 1 || body.Choices[0].Index != 0 || body.Choices[0].Message.Role != "assistant" || body.Choices[0].FinishReason != "stop" || body.Choices[0].Logprobs != nil {
		t.Errorf("choices %+v", body.Choices)
	}
	if want := "ab\"\\\n<>&\u2028é😀"; body.Choices[0].Message.Content != want {
		t.Errorf("content %q, want %q", body.Choices[0].Message.Content, want)
	}
	var raw struct {
		Usage map[string]int `json:"usage"`
	}
	_ = json.Unmarshal(r.body, &raw)
	if raw.Usage["prompt_tokens"] != 6 || raw.Usage["completion_tokens"] != 3 || raw.Usage["total_tokens"] != 9 || len(raw.Usage) != 3 {
		t.Errorf("usage %v", raw.Usage)
	}
	if bytes.ContainsAny(r.body, "\r\n") {
		t.Errorf("the body has a line break")
	}
	// two responses never share an id
	r2 := h.post(userBody("Hi", `"max_tokens":3`))
	var b2 struct{ ID string }
	_ = json.Unmarshal(r2.body, &b2)
	if b2.ID == body.ID {
		t.Errorf("two responses with the id %q", b2.ID)
	}
}

// Every sampled token has a token event, empty ones included, and usage counts them all (a token whose text is held back, EOS,
// the token that completes a stop string).
func TestUsageCountsEveryTokenEvent(t *testing.T) {
	for _, texts := range [][]string{
		{"x"},
		{""},
		{"", "x", "", ""},
		{"", "", "", "", ""},
		{"a", "", "b", "", "c", "", "d"},
	} {
		n := len(texts)
		h := newHarness(t)
		h.eng.set(func(e *fakeEngine) { e.script = say("stop", texts...) })
		want := map[string]int{"prompt_tokens": 6, "completion_tokens": n, "total_tokens": 6 + n}

		r := h.post(userBody("Hi", `"max_tokens":`+strconv.Itoa(n+5)))
		var body struct {
			Usage map[string]int `json:"usage"`
		}
		_ = json.Unmarshal(r.body, &body)
		if len(body.Usage) != 3 || body.Usage["prompt_tokens"] != want["prompt_tokens"] || body.Usage["completion_tokens"] != want["completion_tokens"] || body.Usage["total_tokens"] != want["total_tokens"] {
			t.Errorf("%q non-streaming: usage %v, want %v", texts, body.Usage, want)
		}

		r = h.post(userBody("Hi", `"max_tokens":`+strconv.Itoa(n+5)+`,"stream":true,"stream_options":{"include_usage":true}`))
		events := sseEvents(t, r.body)
		if len(events) != n+4 {
			t.Fatalf("%q streaming: %d events, want %d", texts, len(events), n+4)
		}
		var usage struct {
			Choices []any          `json:"choices"`
			Usage   map[string]int `json:"usage"`
		}
		if err := json.Unmarshal([]byte(events[n+2]), &usage); err != nil {
			t.Fatal(err)
		}
		if len(usage.Choices) != 0 || usage.Choices == nil || len(usage.Usage) != 3 || usage.Usage["completion_tokens"] != n || usage.Usage["prompt_tokens"] != 6 || usage.Usage["total_tokens"] != 6+n {
			t.Errorf("%q streaming: usage event %q, want %v", texts, events[n+2], want)
		}
	}
}

// The grammar of a stream (Section 8.1): role, n token events, finish, usage if asked, [DONE]; n+3 or n+4 events.
func TestStreamEventGrammar(t *testing.T) {
	for _, n := range []int{1, 2, 3, 16, 100} {
		for _, usage := range []string{``, `,"stream_options":{"include_usage":true}`, `,"stream_options":{"include_usage":false}`, `,"stream_options":{"include_usage":null}`, `,"stream_options":null`, `,"stream_options":{"other":1}`} {
			h := newHarness(t)
			texts := make([]string, n)
			for i := range texts {
				if i%3 != 1 {
					texts[i] = "w" + strconv.Itoa(i)
				}
			}
			finish := "length"
			if n%2 == 0 {
				finish = "stop"
			}
			h.eng.set(func(e *fakeEngine) { e.script = say(finish, texts...) })
			r := h.post(userBody("Hi", `"max_tokens":`+strconv.Itoa(n)+`,"stream":true`+usage))
			events := sseEvents(t, r.body)
			wantUsage := strings.Contains(usage, `"include_usage":true`)
			want := n + 3
			if wantUsage {
				want++
			}
			if len(events) != want {
				t.Fatalf("n=%d usage=%v: %d events, want %d", n, wantUsage, len(events), want)
			}
			if events[len(events)-1] != "[DONE]" {
				t.Fatalf("the last event is %q", events[len(events)-1])
			}
			type chunk struct {
				ID      string `json:"id"`
				Object  string `json:"object"`
				Created int64  `json:"created"`
				Model   string `json:"model"`
				Choices []struct {
					Index int `json:"index"`
					Delta map[string]any
					Fin   *string `json:"finish_reason"`
				} `json:"choices"`
				Usage map[string]int `json:"usage"`
			}
			var first chunk
			var text strings.Builder
			for i, ev := range events[:len(events)-1] {
				var c chunk
				if err := json.Unmarshal([]byte(ev), &c); err != nil {
					t.Fatalf("event %d: %v: %q", i, err, ev)
				}
				if i == 0 {
					first = c
				}
				if c.ID != first.ID || c.Created != first.Created || c.Object != "chat.completion.chunk" || c.Model != "sim-7b-v1" {
					t.Fatalf("event %d: common members differ: %q", i, ev)
				}
				switch {
				case i == 0: // role
					d := c.Choices[0].Delta
					if len(c.Choices) != 1 || d["role"] != "assistant" || d["content"] != "" || c.Choices[0].Fin != nil {
						t.Fatalf("role event %q", ev)
					}
				case i <= n: // token events
					d := c.Choices[0].Delta
					s, isStr := d["content"].(string)
					if len(c.Choices) != 1 || !isStr || d["role"] != nil || c.Choices[0].Fin != nil || len(d) != 1 {
						t.Fatalf("token event %d: %q", i, ev)
					}
					if s != texts[i-1] {
						t.Fatalf("token event %d carries %q, want %q", i, s, texts[i-1])
					}
					text.WriteString(s)
				case i == n+1: // finish
					if len(c.Choices) != 1 || len(c.Choices[0].Delta) != 0 || c.Choices[0].Fin == nil || *c.Choices[0].Fin != finish {
						t.Fatalf("finish event %q", ev)
					}
				default: // usage
					if !wantUsage || len(c.Choices) != 0 || c.Usage["completion_tokens"] != n {
						t.Fatalf("usage event %q", ev)
					}
				}
			}
			if strings.Contains(string(r.body), `"usage":null`) {
				// allowed, but this server writes no usage member except in the usage event
				t.Errorf("a chunk carries usage:null")
			}
		}
	}
}

// Any text survives the JSON of an event: quotes, backslashes, line breaks, U+2028, U+FFFD, astral characters.
func TestEventTextRoundTrip(t *testing.T) {
	texts := []string{"\"", "\\", "\n", "\r\n", "\t", "\x00", "\x1f", "<script>&amp;", "\u2028\u2029", "\ufffd", "😀", "淚", "a\x7fb", "é", "\\u00e9", "data: x\n\ndata: y"}
	h := newHarness(t)
	h.eng.set(func(e *fakeEngine) { e.script = say("stop", texts...) })
	r := h.post(userBody("Hi", `"max_tokens":100,"stream":true`))
	events := sseEvents(t, r.body) // fails when an event has a CR or LF inside
	if len(events) != len(texts)+3 {
		t.Fatalf("%d events", len(events))
	}
	for i, tx := range texts {
		var c struct {
			Choices []struct{ Delta struct{ Content string } }
		}
		if err := json.Unmarshal([]byte(events[i+1]), &c); err != nil || c.Choices[0].Delta.Content != tx {
			t.Errorf("token %d: %q -> %q (%v)", i, tx, events[i+1], err)
		}
	}
	// the stream is valid UTF-8 without escaped surrogates
	if bytes.Contains(bytes.ToLower(r.body), []byte(`\ud8`)) {
		t.Errorf("an escaped surrogate in the stream")
	}
	r = h.post(userBody("Hi", `"max_tokens":100`))
	var b struct {
		Choices []struct{ Message struct{ Content string } }
	}
	_ = json.Unmarshal(r.body, &b)
	if got, want := b.Choices[0].Message.Content, strings.Join(texts, ""); got != want {
		t.Errorf("non-streaming content %q, want %q", got, want)
	}
}

// ---- when the status line goes out ----

// The status line of a stream is written with the first token event, not before (openai-subset.md Section 8.3): until then nothing is on the wire.
func TestStatusLineWaitsForTheFirstToken(t *testing.T) {
	h := newHarness(t)
	gate := make(chan struct{})
	h.eng.set(func(e *fakeEngine) { e.script = holdThen(gate, say("stop", "a", "b")) })
	c := h.dial()
	c.send(request(chatPath, []string{"X-IDD-Request-Id: sl-1"}, userBody("Hi", `"max_tokens":9,"stream":true`)))
	waitFor(t, "the job", 5*time.Second, func() bool { return h.eng.submitted() == 1 })
	_ = c.conn.SetReadDeadline(time.Now().Add(250 * time.Millisecond))
	if n, err := c.br.Peek(1); err == nil {
		t.Fatalf("%d bytes arrived before the first token event", n)
	}
	if calls := h.obs.of("response"); len(calls) != 0 {
		t.Fatalf("llm_requests_total was told of a response before its status line: %v", calls)
	}
	close(gate)
	resp, body := c.response(5 * time.Second)
	if resp.StatusCode != 200 || len(sseEvents(t, body)) != 2+3 {
		t.Fatalf("status %d, body %q", resp.StatusCode, body)
	}
}

// The last token event goes out at once like every other one. The response ends, with the finish event or with the body of a
// non-streaming answer, only when the engine has closed the events of the job: then the device has got back what the job held.
func TestResponseEndsAfterItsJob(t *testing.T) {
	h := newHarness(t)
	gate := make(chan struct{})
	h.eng.set(func(e *fakeEngine) {
		e.script = func(j *fakeJob) {
			say("stop", "a", "b")(j)
			j.wait(gate)
		}
	})
	answered := make(chan reply, 1)
	go func() {
		r, err := h.try(userBody("Hi", `"max_tokens":9`), nil)
		if err != nil {
			t.Error(err)
		}
		answered <- r
	}()
	events := make(chan string, 16)
	go func() {
		defer close(events)
		resp, err := h.cli.Post(h.ts.URL+chatPath, "application/json", strings.NewReader(userBody("Hi", `"max_tokens":9,"stream":true`)))
		if err != nil {
			t.Error(err)
			return
		}
		defer resp.Body.Close()
		for sc := bufio.NewScanner(resp.Body); sc.Scan(); {
			if sc.Text() != "" {
				events <- sc.Text()
			}
		}
	}()
	next := func() string {
		t.Helper()
		select {
		case ev := <-events:
			return ev
		case <-time.After(5 * time.Second):
			t.Fatal("no event for 5 s")
			return ""
		}
	}
	for i := 0; i < 3; i++ { // the role event and both token events
		if ev := next(); !strings.Contains(ev, `"finish_reason":null`) {
			t.Fatalf("event %d: %q", i+1, ev)
		}
	}
	waitFor(t, "both jobs", 5*time.Second, func() bool { return h.eng.submitted() == 2 })
	select {
	case ev := <-events:
		t.Fatalf("an event after the last token event, before the job had ended: %q", ev)
	case r := <-answered:
		t.Fatalf("an answer before the job had ended: %d %q", r.status, r.body)
	case <-time.After(100 * time.Millisecond):
	}
	close(gate)
	if finish, done := next(), next(); !strings.Contains(finish, `"finish_reason":"stop"`) || done != "data: [DONE]" {
		t.Fatalf("the end of the stream: %q, %q", finish, done)
	}
	if r := <-answered; r.status != 200 {
		t.Fatalf("the non-streaming answer: %d %q", r.status, r.body)
	}
}

// A job that fails before its first token event is an HTTP 500, streaming or not (the status line has not gone out); it is a 503 if no
// replica could take the job.
func TestFailureBeforeTheFirstToken(t *testing.T) {
	for _, stream := range []bool{true, false} {
		for _, script := range []struct {
			name string
			fn   func(*fakeJob)
		}{
			{"device error", sayThenFail(shared.ErrDevice)},
			{"other error", sayThenFail(errors.New("boom"))},
			{"events closed without a result", func(*fakeJob) {}},
			{"no replica", sayThenFail(shared.ErrNotReady)},
		} {
			status, wantType, retryAfter := 500, "internal_error", ""
			if script.name == "no replica" {
				status, wantType, retryAfter = 503, "overloaded", "1"
			}
			h := newHarness(t)
			h.eng.set(func(e *fakeEngine) { e.script = script.fn })
			extra := `"max_tokens":9`
			if stream {
				extra += `,"stream":true`
			}
			r := h.post(userBody("Hi", extra))
			if r.status != status || r.header.Get("Content-Type") != "application/json" || r.header.Get("Retry-After") != retryAfter {
				t.Fatalf("stream=%v %s: status %d, headers %v", stream, script.name, r.status, r.header)
			}
			typ, param, code, _ := errorObject(t, r)
			if typ != wantType || param != nil || code != nil {
				t.Errorf("stream=%v %s: error object %q %v %v", stream, script.name, typ, param, code)
			}
			calls := h.obs.all()
			if len(calls) != 1 || calls[0].kind != "response" || calls[0].code != status || calls[0].model != "sim-7b-v1" {
				t.Errorf("stream=%v %s: metrics calls %v, want one response of %d", stream, script.name, calls, status)
			}
			if n, _ := h.eng.job(0).cancelInfo(); n != 0 {
				t.Errorf("stream=%v %s: a job that had ended was cancelled", stream, script.name)
			}
		}
	}
	// non-streaming: tokens before the failure do not make it a success, the client has seen none of them
	h := newHarness(t)
	h.eng.set(func(e *fakeEngine) { e.script = sayThenFail(shared.ErrDevice, "a", "b") })
	if r := h.post(userBody("Hi", `"max_tokens":9`)); r.status != 500 {
		t.Errorf("non-streaming, failure after 2 tokens: %d", r.status)
	}
}

// A stream that fails after its status line ends with exactly one error event and nothing else (Section 8.3).
func TestFailureAfterTheStatusLine(t *testing.T) {
	for _, script := range []struct {
		name string
		fn   func(*fakeJob)
	}{
		{"device error", sayThenFail(shared.ErrDevice, "a", "", "c")},
		{"other error", sayThenFail(errors.New("boom"), "a", "")},
		{"one token then error", sayThenFail(shared.ErrDevice, "a")},
		{"events closed without a final event", func(j *fakeJob) { j.emit(tokenEvent(1, "a")); j.emit(tokenEvent(2, "b")) }},
	} {
		for _, usage := range []string{``, `,"stream_options":{"include_usage":true}`} {
			h := newHarness(t)
			h.eng.set(func(e *fakeEngine) { e.script = script.fn })
			r := h.post(userBody("Hi", `"max_tokens":9,"stream":true`+usage))
			if r.status != 200 {
				t.Fatalf("%s: status %d", script.name, r.status)
			}
			events := sseEvents(t, r.body) // the response ended cleanly (a body that ends inside an event fails here)
			last := events[len(events)-1]
			var e struct {
				Error map[string]any `json:"error"`
			}
			if err := json.Unmarshal([]byte(last), &e); err != nil || e.Error == nil {
				t.Fatalf("%s: the last event is %q, not an error event", script.name, last)
			}
			if e.Error["type"] != "internal_error" || e.Error["param"] != nil || e.Error["code"] != nil || e.Error["message"] == "" || len(e.Error) != 4 {
				t.Errorf("%s: error object %v", script.name, e.Error)
			}
			for _, ev := range events[:len(events)-1] {
				if strings.Contains(ev, `"error"`) || ev == "[DONE]" || strings.Contains(ev, `"finish_reason":"`) || strings.Contains(ev, `"usage"`) {
					t.Errorf("%s: %q before the error event", script.name, ev)
				}
			}
			if strings.Contains(string(r.body), "[DONE]") {
				t.Errorf("%s: [DONE] after an error", script.name)
			}
			if calls := h.obs.all(); len(calls) != 1 || calls[0].kind != "response" || calls[0].code != 200 {
				t.Errorf("%s: metrics calls %v, want one response of 200 and no TTFT or TPOT", script.name, calls)
			}
			if n, _ := h.eng.job(0).cancelInfo(); n != 0 {
				t.Errorf("%s: a job that had ended was cancelled", script.name)
			}
		}
	}
}

// ---- the request id on the wire (V29): what Header.Get and httptest.Header.Set cannot make ----

func TestRequestIDOnTheWire(t *testing.T) {
	h := newHarness(t)
	body := userBody("Hi", "")
	do := func(lines ...string) (int, string) {
		t.Helper()
		c := h.dial()
		c.send(request(chatPath, lines, body))
		resp, b := c.response(5 * time.Second)
		return resp.StatusCode, string(b)
	}
	tag := func(n int) string { return h.eng.job(n).Job.Tag }

	// the header is there with an empty value, or only blanks: present and not valid -> 400
	for _, lines := range [][]string{
		{"X-IDD-Request-Id:"},
		{"X-IDD-Request-Id: "},
		{"X-IDD-Request-Id:    "},
		{"X-IDD-Request-Id:\t"},
		{"x-idd-request-id:"},
		{"X-IDD-Request-Id: a", "X-IDD-Request-Id: b"},
		{"X-IDD-Request-Id: a", "x-idd-request-id: a"},
		{"X-IDD-Request-Id: a", "X-IDD-Request-Id:"},
		{"X-IDD-Request-Id: a b"},
		{"X-IDD-Request-Id: a,b"},
		{"X-IDD-Request-Id: a, b"},
		{"X-IDD-Request-Id: \xc3\xa9"},
		{"X-IDD-Request-Id: \xff"},
		{"X-IDD-Request-Id: " + strings.Repeat("x", 65)},
		{"X-IDD-Request-Id: sys:abc"},
		{"X-IDD-Request-Id: spec:abc"},
	} {
		status, b := do(lines...)
		if status != 400 {
			t.Errorf("%q: status %d, want 400 (%.120s)", lines, status, b)
			continue
		}
		var e struct{ Error struct{ Type string } }
		if json.Unmarshal([]byte(b), &e) != nil || e.Error.Type != "invalid_request_error" {
			t.Errorf("%q: body %q", lines, b)
		}
	}
	if h.eng.submitted() != 0 {
		t.Fatalf("%d invalid requests reached the engine", h.eng.submitted())
	}

	// no header: the server chooses a tag of a bounded set that starts with neither sys: nor spec:
	if status, b := do(); status != 200 {
		t.Fatalf("no request id: %d %q", status, b)
	}
	if got := tag(0); !strings.HasPrefix(got, "anon-") || !h.srv.validTag(got) {
		t.Errorf("the tag of a request without request id: %q", got)
	}
	seen := map[string]bool{}
	for i := 0; i < 2100; i++ {
		tag, e := h.srv.requestTag(httptest.NewRequest("POST", chatPath, nil))
		if e != nil || !strings.HasPrefix(tag, "anon-") || !h.srv.validTag(tag) {
			t.Fatalf("the own tag %q (%v)", tag, e)
		}
		seen[tag] = true
	}
	if len(seen) != 1024 {
		t.Errorf("the own tags are %d distinct strings, want a bounded set of 1024", len(seen))
	}

	// a lower-case name is the same header; blanks around the value are not part of it
	for _, c := range []struct{ line, want string }{
		{"x-idd-request-id: lower", "lower"},
		{"X-IDD-REQUEST-ID: upper", "upper"},
		{"X-IDD-Request-Id:   padded  ", "padded"},
		{"X-IDD-Request-Id:\tTAB\t", "TAB"},
		{"X-IDD-Request-Id: " + strings.Repeat("y", 64), strings.Repeat("y", 64)},
		{"X-IDD-Request-Id: a.b_c:d/e@f=g+h-i", "a.b_c:d/e@f=g+h-i"},
		{"X-IDD-Request-Id: SYS:upper", "SYS:upper"},
	} {
		before := h.eng.submitted()
		if status, b := do(c.line); status != 200 {
			t.Errorf("%q: %d %.100s", c.line, status, b)
			continue
		}
		if got := tag(before); got != c.want {
			t.Errorf("%q: tag %q, want %q", c.line, got, c.want)
		}
	}
}

// ---- body sizes and short bodies (V34, V35) ----

func TestBodySize(t *testing.T) {
	h := newHarness(t)
	limit := int(h.p.Limits.MaxBodyBytes)
	pad := func(total int) string { // a valid body of exactly total bytes: the padding is an unknown member
		head := `{"model":"sim-7b-v1","messages":[{"role":"user","content":"Hi"}],"pad":"`
		tail := `"}`
		return head + strings.Repeat("p", total-len(head)-len(tail)) + tail
	}
	// exactly the limit: not refused for its size
	if r := h.post(pad(limit)); r.status != 200 {
		t.Errorf("a body of exactly %d bytes: %d %.100s", limit, r.status, r.body)
	}
	if r := h.post(pad(limit - 1)); r.status != 200 {
		t.Errorf("a body of %d bytes: %d", limit-1, r.status)
	}

	// one byte more: 413, sent while the client is still writing or after it has written everything
	big := pad(limit + 1)
	for i, tc := range []struct {
		name string
		send string
	}{{"headers only", ""}, {"the whole body", big}} {
		c := h.dial()
		var wg sync.WaitGroup
		wg.Add(1)
		go func() { // the client writes while it reads, as the grader does; a reset after the answer is fine
			defer wg.Done()
			_, _ = c.conn.Write(request(chatPath, []string{"X-IDD-Request-Id: big-" + strconv.Itoa(i), "Content-Length: " + strconv.Itoa(len(big))}, tc.send))
		}()
		resp, b := c.response(10 * time.Second)
		if resp.StatusCode != 413 {
			t.Errorf("%s: %d, want 413", tc.name, resp.StatusCode)
		}
		var e struct {
			Error struct {
				Type  string
				Code  any
				Param any
			}
		}
		if err := json.Unmarshal(b, &e); err != nil || e.Error.Type != "invalid_request_error" || e.Error.Code != nil {
			t.Errorf("%s: body %q", tc.name, b)
		}
		_ = c.conn.Close()
		wg.Wait()
	}
	if got := h.eng.submitted(); got != 2 {
		t.Errorf("%d jobs reached the engine, want the 2 valid requests", got)
	}
	if h.srv.InFlight() != 0 {
		t.Errorf("in flight: %d", h.srv.InFlight())
	}
	// a chunked body (the grader sends none): read up to the limit, and refused beyond it
	c := h.dial()
	small := userBody("Hi", "")
	c.send([]byte("POST " + chatPath + " HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer " + activeKey +
		"\r\nX-IDD-Request-Id: chunky\r\nTransfer-Encoding: chunked\r\n\r\n" +
		strconv.FormatInt(int64(len(small)), 16) + "\r\n" + small + "\r\n0\r\n\r\n"))
	if resp, b := c.response(5 * time.Second); resp.StatusCode != 200 {
		t.Errorf("a chunked body: %d %.100s", resp.StatusCode, b)
	}
}

// The client closes before the body is complete: no request, no response, nothing in flight (Section 2.1).
func TestShortBody(t *testing.T) {
	for _, rst := range []bool{false, true} {
		h := newHarness(t)
		body := userBody("Hi", "")
		c := h.dial()
		c.send(request(chatPath, []string{"X-IDD-Request-Id: short-1", "Content-Length: " + strconv.Itoa(len(body)+500)}, body))
		time.Sleep(50 * time.Millisecond) // the server is waiting for the rest
		if h.srv.InFlight() != 0 {
			t.Errorf("a request whose body is incomplete is in flight")
		}
		if rst {
			c.closeRST()
		} else {
			c.closeFIN()
			_ = c.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
			if b, err := io.ReadAll(c.br); len(b) != 0 {
				t.Errorf("FIN: the server answered a request with an incomplete body: %q (%v)", b, err)
			}
		}
		time.Sleep(50 * time.Millisecond)
		if h.eng.submitted() != 0 || len(h.obs.all()) != 0 || h.srv.InFlight() != 0 {
			t.Errorf("rst=%v: jobs %d, metrics %v, in flight %d", rst, h.eng.submitted(), h.obs.all(), h.srv.InFlight())
		}
		if r := h.post(userBody("Hi", "")); r.status != 200 {
			t.Errorf("rst=%v: the server does not serve after that: %d", rst, r.status)
		}
	}
}

// ---- 503 (V36 to V38) ----

func check503(t *testing.T, name string, r reply) {
	t.Helper()
	if r.status != 503 {
		t.Errorf("%s: status %d, want 503 (%.100s)", name, r.status, r.body)
		return
	}
	typ, param, code, _ := errorObject(t, r)
	if typ != "overloaded" || param != nil || code != nil {
		t.Errorf("%s: error object %q %v %v", name, typ, param, code)
	}
	if ra := r.header.Get("Retry-After"); ra != "1" {
		t.Errorf("%s: Retry-After %q, want 1", name, ra)
	}
	if r.header.Get("Content-Type") != "application/json" {
		t.Errorf("%s: Content-Type %q", name, r.header.Get("Content-Type"))
	}
}

func TestNotLoaded(t *testing.T) {
	h := newHarness(t)
	h.eng.set(func(e *fakeEngine) { e.started = false })
	for _, stream := range []string{``, `,"stream":true`} {
		start := time.Now()
		r := h.post(userBody("Hi", `"max_tokens":5`+stream))
		check503(t, "not loaded"+stream, r)
		if d := time.Since(start); d > time.Second {
			t.Errorf("answered after %v, the card allows 1000 ms", d)
		}
	}
	// also an invalid request gets the 503 first (free in the card), but nothing is submitted
	check503(t, "not loaded, invalid", h.post(`not json`))
	if h.eng.submitted() != 0 || h.srv.InFlight() != 0 {
		t.Errorf("jobs %d, in flight %d", h.eng.submitted(), h.srv.InFlight())
	}
	// the 503 is counted like any response
	for _, c := range h.obs.all() {
		if c.kind != "response" || c.code != 503 || c.model != "unknown" {
			t.Errorf("metrics call %+v", c)
		}
	}
	// loaded: served
	h.eng.set(func(e *fakeEngine) { e.started = true })
	if r := h.post(userBody("Hi", "")); r.status != 200 {
		t.Errorf("after the load: %d", r.status)
	}
}

func TestEngineRefusesTheJob(t *testing.T) {
	h := newHarness(t)
	h.eng.set(func(e *fakeEngine) { e.submitErr = shared.ErrNotReady })
	check503(t, "ErrNotReady", h.post(userBody("Hi", "")))
	h.eng.set(func(e *fakeEngine) { e.submitErr = shared.ErrShuttingDown })
	check503(t, "ErrShuttingDown", h.post(userBody("Hi", `"stream":true`)))
	h.eng.set(func(e *fakeEngine) { e.submitErr = errors.New("something else") })
	r := h.post(userBody("Hi", ""))
	if typ, _, _, _ := errorObject(t, r); r.status != 500 || typ != "internal_error" {
		t.Errorf("another error: %d %q", r.status, typ)
	}
	if h.srv.InFlight() != 0 {
		t.Errorf("in flight: %d", h.srv.InFlight())
	}
}

func TestTokenizerFailure(t *testing.T) {
	h := newHarness(t)
	h.tok.mu.Lock()
	h.tok.err = errors.New("tokenizer down")
	h.tok.mu.Unlock()
	r := h.post(userBody("Hi", ""))
	if typ, _, _, _ := errorObject(t, r); r.status != 500 || typ != "internal_error" {
		t.Errorf("%d %q", r.status, typ)
	}
	if h.eng.submitted() != 0 || h.srv.InFlight() != 0 {
		t.Errorf("jobs %d, in flight %d", h.eng.submitted(), h.srv.InFlight())
	}
}

// A panic in one request is that request's 500; the server goes on.
func TestPanicInTheHandler(t *testing.T) {
	h := newHarness(t)
	h.tok.mu.Lock()
	h.tok.panicWith = "boom"
	h.tok.mu.Unlock()
	r := h.post(userBody("Hi", ""))
	if typ, _, _, _ := errorObject(t, r); r.status != 500 || typ != "internal_error" {
		t.Errorf("%d %q", r.status, typ)
	}
	if !strings.Contains(h.logs.String(), "panic in the handler") {
		t.Errorf("the panic is not in the log")
	}
	h.tok.mu.Lock()
	h.tok.panicWith = nil
	h.tok.mu.Unlock()
	if r := h.post(userBody("Hi", "")); r.status != 200 {
		t.Errorf("the next request: %d", r.status)
	}
	// The 200 body is flushed before the handler's deferred release. Wait for it to return.
	h.ts.Close()
	if h.srv.InFlight() != 0 {
		t.Errorf("in flight: %d", h.srv.InFlight())
	}
	h.expectPanicLog = true
}

func TestShutdown(t *testing.T) {
	h := newHarness(t)
	gate := make(chan struct{})
	h.eng.set(func(e *fakeEngine) { e.script = holdThen(gate, say("stop", "a", "b")) })
	done := make(chan reply, 1)
	go func() {
		r, err := h.try(userBody("Hi", `"max_tokens":9`), nil)
		if err != nil {
			t.Error(err)
		}
		done <- r
	}()
	waitFor(t, "the job", 5*time.Second, func() bool { return h.eng.submitted() == 1 })
	if h.srv.ShuttingDown() {
		t.Fatal("ShuttingDown before BeginShutdown")
	}
	h.srv.BeginShutdown()
	if !h.srv.ShuttingDown() {
		t.Fatal("not ShuttingDown after BeginShutdown")
	}
	for _, extra := range []string{``, `,"stream":true`} {
		check503(t, "after BeginShutdown"+extra, h.post(userBody("Hi", `"max_tokens":9`+extra)))
	}
	if got := h.srv.InFlight(); got != 1 {
		t.Errorf("in flight %d, want the one request that was accepted before", got)
	}
	close(gate)
	r := <-done
	if r.status != 200 {
		t.Fatalf("the request accepted before BeginShutdown: %d %.100s", r.status, r.body)
	}
	waitFor(t, "the drain", 5*time.Second, func() bool { return h.srv.InFlight() == 0 })
	if h.eng.submitted() != 1 {
		t.Errorf("a request after BeginShutdown reached the engine")
	}
}

// A request already admitted when the fleet checks readiness stays in the
// drain. A later request is refused before it reaches the fleet.
func TestShutdownDuringReadinessCheck(t *testing.T) {
	h := newHarness(t)
	h.eng.set(func(e *fakeEngine) { e.startedHook = h.srv.BeginShutdown })
	if r := h.post(userBody("Hi", "")); r.status != 200 {
		t.Fatalf("accepted request failed: %d", r.status)
	}
	check503(t, "after shutdown", h.post(userBody("Hi", "")))
	if h.eng.submitted() != 1 || h.srv.InFlight() != 0 {
		t.Errorf("jobs %d, in flight %d", h.eng.submitted(), h.srv.InFlight())
	}
}

func TestInFlightLimit(t *testing.T) {
	h := newHarness(t)
	gate := make(chan struct{})
	h.eng.set(func(e *fakeEngine) { e.script = holdThen(gate, say("stop", "ok")) })
	limit := h.p.Limits.MaxInFlight
	var wg sync.WaitGroup
	results := make(chan reply, limit)
	for i := 0; i < limit; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := h.try(userBody("Hi", `"stream":true`), nil)
			if err != nil {
				t.Error(err)
			}
			results <- r
		}()
	}
	waitFor(t, "the jobs", 30*time.Second, func() bool { return h.eng.submitted() == limit })
	if got := h.srv.InFlight(); got != limit {
		t.Fatalf("in flight %d, want %d", got, limit)
	}
	// the next request is refused within 100 ms, with Retry-After (Section 11); the timing may be disturbed by the host: three tries
	var d time.Duration
	for try := 0; try < 3; try++ {
		start := time.Now()
		r := h.post(userBody("Hi", `"stream":true`))
		d = time.Since(start)
		check503(t, "over the limit", r)
		if d < 100*time.Millisecond {
			break
		}
	}
	t.Logf("the request over the limit was refused after %v", d)
	if d >= 100*time.Millisecond {
		t.Errorf("the refusal took %v, the card allows 100 ms", d)
	}
	if got := h.srv.InFlight(); got != limit {
		t.Errorf("a refused request is counted: in flight %d", got)
	}
	if got := h.eng.submitted(); got != limit {
		t.Errorf("a refused request reached the engine: %d jobs", got)
	}
	close(gate)
	wg.Wait()
	close(results)
	for r := range results {
		if r.status != 200 {
			t.Fatalf("a request below the limit: %d %.100s", r.status, r.body)
		}
	}
	waitFor(t, "the drain", 5*time.Second, func() bool { return h.srv.InFlight() == 0 })
	// the count is back: the full limit is available again
	if r := h.post(userBody("Hi", "")); r.status != 200 {
		t.Errorf("after the drain: %d", r.status)
	}
}

// 512 requests at once: as many as the in-flight limit allows are served, the others are refused at once.
func TestOverloadBurst(t *testing.T) {
	h := newHarness(t)
	gate := make(chan struct{})
	h.eng.set(func(e *fakeEngine) { e.script = holdThen(gate, say("stop", "ok")) })
	const n = 512
	var wg sync.WaitGroup
	refused := make(chan time.Duration, n)
	served := make(chan int, n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			t0 := time.Now()
			r, err := h.try(userBody("Hi", `"max_tokens":50,"stream":true`), nil)
			if err != nil {
				t.Error(err)
				return
			}
			if r.status == 503 {
				refused <- time.Since(t0)
			} else {
				served <- r.status
			}
		}()
	}
	close(start)
	var worst time.Duration
	for i := 0; i < n-h.p.Limits.MaxInFlight; i++ {
		select {
		case d := <-refused:
			worst = max(worst, d)
		case <-time.After(20 * time.Second):
			t.Fatalf("only %d of %d refusals", i, n-h.p.Limits.MaxInFlight)
		}
	}
	t.Logf("the slowest of %d refusals took %v", n-h.p.Limits.MaxInFlight, worst)
	if worst > 2*time.Second {
		t.Errorf("a refusal took %v", worst)
	}
	if got := h.eng.submitted(); got != h.p.Limits.MaxInFlight {
		t.Errorf("%d jobs submitted, want %d", got, h.p.Limits.MaxInFlight)
	}
	close(gate)
	wg.Wait()
	close(served)
	count := 0
	for s := range served {
		if s != 200 {
			t.Errorf("a served request: %d", s)
		}
		count++
	}
	if count != h.p.Limits.MaxInFlight {
		t.Errorf("%d served, want %d", count, h.p.Limits.MaxInFlight)
	}
	waitFor(t, "the drain", 5*time.Second, func() bool { return h.srv.InFlight() == 0 })
}

// ---- the client goes away (Section 13) ----

// disconnect is a client that goes away.
type disconnect struct {
	name   string
	stream bool
	tokens int  // the token events of the job before the client closes; the client of a stream has read them
	final  bool // the last of them is the last one of the job, and only the end of the job is still to come
	rst    bool
}

// Closing a connection reaches the engine at once, as a Cancel: while the job is queued, in the middle of a stream, and between the
// last token and the end of the job.
func TestDisconnect(t *testing.T) {
	for _, d := range []disconnect{
		{"queued stream FIN", true, 0, false, false},
		{"queued stream RST", true, 0, false, true},
		{"queued non-streaming FIN", false, 0, false, false},
		{"queued non-streaming RST", false, 0, false, true},
		{"mid-stream FIN", true, 2, false, false},
		{"mid-stream RST", true, 2, false, true},
		{"stream with its last token FIN", true, 2, true, false},
		{"non-streaming with its last token RST", false, 2, true, true},
	} {
		t.Run(d.name, func(t *testing.T) {
			var latency time.Duration
			for attempt := 1; attempt <= 3; attempt++ { // the host is shared: a late Cancel is tried again, a systematic delay fails all three
				latency = disconnectOnce(t, d)
				t.Logf("attempt %d: the engine was told %v after the close", attempt, latency)
				if latency < 50*time.Millisecond {
					return
				}
			}
			t.Errorf("the engine was told %v after the close, three times; want less than 50 ms", latency)
		})
	}
}

func disconnectOnce(t *testing.T, d disconnect) time.Duration {
	h := newHarness(t)
	h.eng.set(func(e *fakeEngine) {
		e.script = func(j *fakeJob) {
			for i := 1; i <= d.tokens; i++ {
				ev := tokenEvent(i, "t")
				if d.final && i == d.tokens {
					ev.Final, ev.Finish = true, "stop"
				}
				if !j.emit(ev) {
					return
				}
			}
			j.wait(nil) // until cancelled
		}
	})
	extra := `"max_tokens":50`
	if d.stream {
		extra += `,"stream":true`
	}
	answering := d.stream && d.tokens > 0
	c := h.dial()
	c.send(request(chatPath, []string{"X-IDD-Request-Id: dc-1"}, userBody("Hi", extra)))
	waitFor(t, "the job", 5*time.Second, func() bool { return h.eng.submitted() == 1 })
	if h.srv.InFlight() != 1 {
		t.Fatalf("in flight %d", h.srv.InFlight())
	}
	if answering {
		resp, err := http.ReadResponse(c.br, nil)
		if err != nil {
			t.Fatal(err)
		}
		br := bufio.NewReader(resp.Body)
		for seen := 0; seen < d.tokens+1; { // the role event and the token events
			_ = c.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			line, err := br.ReadString('\n')
			if err != nil {
				t.Fatalf("reading the stream: %v", err)
			}
			if strings.HasPrefix(line, "data: ") {
				seen++
			}
		}
	} else {
		_ = c.conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		if _, err := c.br.Peek(1); err == nil {
			t.Fatal("bytes arrived before the first token of a stream or the end of a job")
		}
		_ = c.conn.SetReadDeadline(time.Time{})
	}
	job := h.eng.job(0)
	if n, _ := job.cancelInfo(); n != 0 {
		t.Fatal("cancelled before the close")
	}
	closedAt := time.Now()
	if d.rst {
		c.closeRST()
	} else {
		c.closeFIN()
	}
	waitFor(t, "the Cancel", 5*time.Second, func() bool { n, _ := job.cancelInfo(); return n > 0 })
	_, at := job.cancelInfo()
	waitFor(t, "the request to leave the count", 5*time.Second, func() bool { return h.srv.InFlight() == 0 })
	time.Sleep(20 * time.Millisecond)
	if n, _ := job.cancelInfo(); n != 1 {
		t.Errorf("Cancel called %d times, want once", n)
	}
	calls := h.obs.all()
	if !answering && len(calls) != 0 {
		t.Errorf("a request cancelled before its status line is in the metrics: %v", calls)
	}
	if answering && (len(calls) != 1 || calls[0].kind != "response" || calls[0].code != 200) {
		t.Errorf("a stream cancelled after its status line: metrics %v, want one response of 200 and no TTFT or TPOT", calls)
	}
	return at.Sub(closedAt)
}

// Cancel is for jobs that did not end: it is not called for a job whose events the handler has seen to their end.
func TestNoCancelAfterTheJobEnded(t *testing.T) {
	h := newHarness(t)
	for i, script := range []func(*fakeJob){say("stop", "a"), say("length", "a", "b", "c"), sayThenFail(shared.ErrDevice, "a"), sayThenFail(shared.ErrDevice)} {
		for _, stream := range []string{``, `,"stream":true`} {
			h.eng.set(func(e *fakeEngine) { e.script = script })
			before := h.eng.submitted()
			h.post(userBody("Hi", `"max_tokens":9`+stream))
			if n, _ := h.eng.job(before).cancelInfo(); n != 0 {
				t.Errorf("script %d%s: a job that had ended was cancelled %d times", i, stream, n)
			}
		}
	}
}

// ---- what reaches the engine ----

func TestJobFields(t *testing.T) {
	h := newHarness(t)
	submit := func(extra string, hdr ...string) *shared.Job {
		t.Helper()
		before := h.eng.submitted()
		if r := h.post(userBody("Hi", extra), hdr...); r.status != 200 {
			t.Fatalf("%s: %d %.100s", extra, r.status, r.body)
		}
		return h.eng.job(before).Job
	}
	j := submit(``, "X-IDD-Request-Id", "tag.1")
	if j.Tag != "tag.1" || j.MaxTokens != 256 || j.Sampling != (shared.Sampling{TopP: 1}) || len(j.Stops) != 0 || len(j.Prompt) != 6 {
		t.Errorf("defaults: %+v", j)
	}
	j = submit(`"max_tokens":17,"temperature":0.7,"top_p":0.9,"seed":-1,"stop":["a","b","a"]`)
	if j.MaxTokens != 17 || j.Sampling.Temperature != float32(0.7) || j.Sampling.TopP != float32(0.9) || j.Sampling.Seed != math.MaxUint64 || strings.Join(j.Stops, ",") != "a,b" {
		t.Errorf("%+v", j)
	}
	// temperature 0 and no seed: the seed is 0 (it does not matter to the device); with a seed it is passed
	if j = submit(`"temperature":0`); j.Sampling.Seed != 0 {
		t.Errorf("seed %d", j.Sampling.Seed)
	}
	if j = submit(`"seed":123456789012345678`); j.Sampling.Seed != 123456789012345678 {
		t.Errorf("seed %d", j.Sampling.Seed)
	}
	// temperature above 0 and no seed: the server chooses one, a different one for each request; an explicit seed 0 is kept
	seeds := map[uint64]bool{}
	for i := 0; i < 20; i++ {
		seeds[submit(`"temperature":0.5`).Sampling.Seed] = true
	}
	if len(seeds) < 19 {
		t.Errorf("the chosen seeds repeat: %d distinct of 20", len(seeds))
	}
	if j = submit(`"temperature":0.5,"seed":0`); j.Sampling.Seed != 0 {
		t.Errorf("an explicit seed 0 was replaced by %d", j.Sampling.Seed)
	}
	// a temperature that rounds to 0 in binary32 is still a sampling request: the server still chooses the seed
	if j = submit(`"temperature":1e-300`); j.Sampling.Temperature != 0 || j.Sampling.Seed == 0 {
		t.Errorf("temperature 1e-300: %+v", j.Sampling)
	}
	// the messages: the escapes of a lone surrogate became U+FFFD before the tokenizer saw them
	if r := h.post(`{"model":"sim-7b-v1","messages":[{"role":"system","content":"a\udc00b"},{"role":"user","content":"\ud83d\ude00"}]}`); r.status != 200 {
		t.Fatal(r.status)
	}
	got := h.tok.lastMessages()
	if len(got) != 2 || got[0].Content != "a\ufffdb" || got[1].Content != "😀" || got[0].Role != "system" || got[1].Role != "user" {
		t.Errorf("messages %q", got)
	}
}

// ---- the metrics (observability.md Section 1) ----

func TestMetering(t *testing.T) {
	// a streaming success: the response (status line) first, then TTFT and TPOT once each
	h := newHarness(t)
	h.eng.set(func(e *fakeEngine) {
		e.script = func(j *fakeJob) {
			j.sleep(80 * time.Millisecond)
			for i, tx := range []string{"a", "b", "c"} {
				ev := tokenEvent(i+1, tx)
				if i == 2 {
					ev.Final, ev.Finish = true, "stop"
				}
				j.emit(ev)
				j.sleep(40 * time.Millisecond)
			}
		}
	})
	r := h.post(userBody("Hi", `"max_tokens":9,"stream":true`))
	if r.status != 200 {
		t.Fatal(r.status)
	}
	calls := h.obs.all()
	if len(calls) != 3 || calls[0].kind != "response" || calls[0].code != 200 || calls[0].model != "sim-7b-v1" || calls[1].kind != "ttft" || calls[2].kind != "tpot" {
		t.Fatalf("calls %+v, want response(sim-7b-v1, 200), ttft, tpot", calls)
	}
	if d := calls[1].d; d < 80*time.Millisecond || d > 3*time.Second {
		t.Errorf("TTFT %v, the first token came after 80 ms", d)
	}
	// the time after the last token event, before the job ends, does not count
	if d := calls[2].d; d < 30*time.Millisecond || d > 2*time.Second {
		t.Errorf("TPOT %v, tokens were 40 ms apart", d)
	}

	// one token: TTFT, no TPOT
	h = newHarness(t)
	h.post(userBody("Hi", `"stream":true`))
	if calls := h.obs.all(); len(calls) != 2 || calls[0].kind != "response" || calls[1].kind != "ttft" {
		t.Errorf("one token: %+v", calls)
	}

	// non-streaming: the times of the engine; TPOT = (last - first) / (n - 1)
	h = newHarness(t)
	h.eng.set(func(e *fakeEngine) {
		e.script = func(j *fakeJob) {
			t0 := time.Now().Add(50 * time.Millisecond)
			for i := 0; i < 5; i++ {
				ev := tokenEvent(i+1, "x")
				ev.At = t0.Add(time.Duration(i) * 20 * time.Millisecond)
				if i == 4 {
					ev.Final, ev.Finish = true, "length"
				}
				j.emit(ev)
			}
		}
	})
	h.post(userBody("Hi", `"max_tokens":5`))
	calls = h.obs.all()
	if len(calls) != 3 || calls[0].kind != "response" || calls[1].kind != "ttft" || calls[2].kind != "tpot" {
		t.Fatalf("non-streaming calls %+v", calls)
	}
	if d := calls[1].d; d < 40*time.Millisecond || d > 3*time.Second {
		t.Errorf("non-streaming TTFT %v, the first token was stamped about 50 ms ahead", d)
	}
	if d := calls[2].d; d != 20*time.Millisecond {
		t.Errorf("non-streaming TPOT %v, want (last - first) / 4 = 20 ms", d)
	}

	// labels and codes
	h = newHarness(t)
	for _, c := range []struct {
		name  string
		body  string
		hdr   []string
		model string
		code  int
	}{
		{"served model, success", userBody("Hi", ""), nil, "sim-7b-v1", 200},
		{"served model, invalid member", userBody("Hi", `"max_tokens":0`), nil, "sim-7b-v1", 400},
		{"served model, context", userBody(strings.Repeat("a", 9000), ""), nil, "sim-7b-v1", 400},
		{"another model", `{"model":"other","messages":[{"role":"user","content":"x"}]}`, nil, "unknown", 404},
		{"another model, invalid member", `{"model":"other","messages":[],"max_tokens":0}`, nil, "unknown", 400},
		{"no model", `{"messages":[{"role":"user","content":"x"}]}`, nil, "unknown", 400},
		{"not JSON", `nope`, nil, "unknown", 400},
		{"not an object", `[]`, nil, "unknown", 400},
		{"bad request id", userBody("Hi", ""), []string{"X-IDD-Request-Id", "sys:x"}, "unknown", 400},
		{"unknown key", userBody("Hi", ""), []string{"Authorization", "Bearer sk-x"}, "unknown", 401},
		{"suspended tenant", userBody("Hi", ""), []string{"Authorization", "Bearer " + suspendedKey}, "unknown", 403},
	} {
		before := len(h.obs.of("response"))
		r := h.post(c.body, c.hdr...)
		resp := h.obs.of("response")
		if r.status != c.code || len(resp) != before+1 || resp[before].model != c.model || resp[before].code != c.code {
			t.Errorf("%s: status %d, metrics %+v, want %s %d", c.name, r.status, resp[before:], c.model, c.code)
		}
	}
	// not counted: other paths and methods
	n := len(h.obs.all())
	for _, c := range []struct{ method, path string }{{"GET", chatPath}, {"PUT", chatPath}, {"DELETE", chatPath}, {"POST", "/v1/models"}, {"GET", "/"}, {"POST", chatPath + "/"}, {"POST", "/v1/completions"}} {
		req, _ := http.NewRequest(c.method, h.ts.URL+c.path, strings.NewReader(userBody("Hi", "")))
		resp, err := h.cli.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		want := 404
		if c.path == chatPath {
			want = 405
		}
		if resp.StatusCode != want || resp.Header.Get("Content-Type") != "application/json" {
			t.Errorf("%s %s: %d %q", c.method, c.path, resp.StatusCode, resp.Header.Get("Content-Type"))
		}
		if want == 405 && resp.Header.Get("Allow") != "POST" {
			t.Errorf("%s %s: Allow %q", c.method, c.path, resp.Header.Get("Allow"))
		}
		var e struct{ Error struct{ Type string } }
		if json.Unmarshal(b, &e) != nil || e.Error.Type == "" {
			t.Errorf("%s %s: body %q", c.method, c.path, b)
		}
	}
	if len(h.obs.all()) != n {
		t.Errorf("other paths and methods are in the metrics: %v", h.obs.all()[n:])
	}
}

// ---- many requests at once, for the race detector ----

func TestConcurrentMix(t *testing.T) {
	h := newHarness(t)
	h.eng.set(func(e *fakeEngine) {
		e.script = func(j *fakeJob) {
			switch j.Job.MaxTokens { // the scenario is in max_tokens
			case 7:
				j.emit(shared.Event{Err: shared.ErrDevice})
			case 8:
				sayThenFail(shared.ErrDevice, "a", "b")(j)
			case 9:
				j.sleep(30 * time.Millisecond)
				say("stop", "x", "", "z")(j)
			default:
				say("length", "a", "", "c", "d")(j)
			}
		}
	})
	const n = 160
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			scenario := i % 8
			stream := i%2 == 0
			extra := `"max_tokens":` + strconv.Itoa(10+i%5)
			wantStatus := 200
			switch scenario {
			case 0:
				extra = `"max_tokens":7`
				wantStatus = 500
			case 1:
				extra = `"max_tokens":8`
				wantStatus = 500
				if stream {
					wantStatus = 200
				}
			case 2:
				extra = `"max_tokens":9`
			case 3:
				extra = `"max_tokens":0`
				wantStatus = 400
			case 4:
				extra = `"stop":""`
				wantStatus = 400
			}
			if stream {
				extra += `,"stream":true,"stream_options":{"include_usage":true}`
			}
			r, err := h.try(userBody("Hi", extra), nil)
			if err != nil {
				t.Errorf("request %d: %v", i, err)
				return
			}
			if r.status != wantStatus {
				t.Errorf("request %d (scenario %d, stream %v): status %d, want %d", i, scenario, stream, r.status, wantStatus)
			}
		}()
	}
	wg.Wait()
	waitFor(t, "the drain", 5*time.Second, func() bool { return h.srv.InFlight() == 0 })
}

// After a mixed load with clients that close in every way, nothing is left running: no handler, no waiting goroutine, no count.
func TestNoLeftovers(t *testing.T) {
	h := newHarness(t)
	h.eng.set(func(e *fakeEngine) {
		e.script = func(j *fakeJob) {
			if j.Job.MaxTokens == 20 { // a job that never produces anything: only a Cancel ends it
				j.wait(nil)
				return
			}
			say("stop", "a", "", "c")(j)
		}
	})
	warm := h.post(userBody("Hi", `"max_tokens":5`))
	if warm.status != 200 {
		t.Fatal(warm.status)
	}
	h.cli.CloseIdleConnections()
	time.Sleep(50 * time.Millisecond)
	base := runtime.NumGoroutine()

	const n = 120
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			switch i % 6 {
			case 0:
				h.try(userBody("Hi", `"max_tokens":5`), nil)
			case 1:
				h.try(userBody("Hi", `"max_tokens":5,"stream":true,"stream_options":{"include_usage":true}`), nil)
			case 2, 3, 4, 5: // a client that leaves while the job is queued: FIN or RST, streaming or not
				conn, err := net.Dial("tcp", h.addr())
				if err != nil {
					t.Error(err)
					return
				}
				extra := `"max_tokens":20`
				if i%6 == 3 || i%6 == 5 {
					extra += `,"stream":true`
				}
				_, _ = conn.Write(request(chatPath, []string{"X-IDD-Request-Id: leak-" + strconv.Itoa(i)}, userBody("Hi", extra)))
				time.Sleep(time.Duration(i%7) * time.Millisecond)
				tc := conn.(*net.TCPConn)
				if i%6 >= 4 {
					_ = tc.SetLinger(0)
					_ = tc.Close()
				} else {
					_ = tc.CloseWrite()
					_ = tc.Close()
				}
			}
		}()
	}
	wg.Wait()
	waitFor(t, "every request to leave the count", 10*time.Second, func() bool { return h.srv.InFlight() == 0 })
	// every job of the engine has ended: the script returned and Events was closed
	h.eng.mu.Lock()
	jobs := append([]*fakeJob(nil), h.eng.jobs...)
	h.eng.mu.Unlock()
	for _, j := range jobs {
		select {
		case <-j.done:
		case <-time.After(10 * time.Second):
			t.Fatalf("a job of the engine never ended: %+v", j.Job)
		}
	}
	h.cli.CloseIdleConnections()
	waitFor(t, "the goroutines to end", 10*time.Second, func() bool { return runtime.NumGoroutine() <= base+2 })
}
