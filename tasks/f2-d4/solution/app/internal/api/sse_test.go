// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"bytes"
	"encoding/json"
	"math/rand/v2"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

// jsonString is encoding/json's encoding of s with HTML escaping off, the reference of appendJSONString.
func jsonString(t testing.TB, s string) string {
	t.Helper()
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		t.Fatal(err)
	}
	return strings.TrimSuffix(b.String(), "\n")
}

// sameAsEncodingJSON reports whether got is what encoding/json writes for s: the same bytes when s is valid UTF-8; otherwise the same
// string once decoded (encoding/json has written an invalid byte as the escape of U+FFFD or as the character itself, by version).
func sameAsEncodingJSON(t testing.TB, s, got string) bool {
	t.Helper()
	want := jsonString(t, s)
	if got == want {
		return true
	}
	if utf8.ValidString(s) {
		return false
	}
	var a, b string
	return json.Unmarshal([]byte(got), &a) == nil && json.Unmarshal([]byte(want), &b) == nil && a == b
}

func TestAppendJSONString(t *testing.T) {
	cases := []string{
		"", "plain", `"`, `\`, "\n", "\r", "\t", "\b", "\f", "\x00", "\x01", "\x1f", "\x7f", " ", "<>&", "é", "淚愕", "😀", "\u2028", "\u2029", "\u2027", "\u202a",
		"\ufffd", "a\ufffdb", "\xff", "a\xffb", "\xc3", "\xe6\x84", "\xf0\x9f\x98", "\xed\xa0\x80", "\xc0\x80", "\xf4\x90\x80\x80",
		"mixed \"quotes\" and \\ slashes\nand\ttabs and \u2028 and \xff and 😀",
	}
	for i := 0; i < 256; i++ {
		cases = append(cases, string([]byte{byte(i)}), "a"+string([]byte{byte(i)})+"z")
	}
	for _, s := range cases {
		got := string(appendJSONString(nil, s))
		if !sameAsEncodingJSON(t, s, got) {
			t.Errorf("appendJSONString(%q) = %s, encoding/json writes %s", s, got, jsonString(t, s))
		}
		if !utf8.ValidString(got) || strings.ContainsAny(got, "\r\n") {
			t.Errorf("appendJSONString(%q) = %q is not a single line of valid UTF-8", s, got)
		}
		var back string
		if err := json.Unmarshal([]byte(got), &back); err != nil {
			t.Errorf("appendJSONString(%q) = %s does not decode: %v", s, got, err)
		} else if utf8.ValidString(s) && back != s {
			t.Errorf("appendJSONString(%q) decodes to %q", s, back)
		}
	}
	// random strings of all kinds of bytes
	rng := rand.New(rand.NewPCG(1, 2))
	alphabet := []string{"a", "Z", "0", " ", `"`, `\`, "\n", "\x00", "\x1f", "\x7f", "é", "淚", "😀", "\u2028", "\u2029", "\ufffd", "\xff", "\xc3", "\xe6\x84", "<", ">", "&"}
	for i := 0; i < 20000; i++ {
		var b strings.Builder
		for n := rng.IntN(12); n > 0; n-- {
			b.WriteString(alphabet[rng.IntN(len(alphabet))])
		}
		s := b.String()
		if got := string(appendJSONString(nil, s)); !sameAsEncodingJSON(t, s, got) {
			t.Fatalf("appendJSONString(%q) = %s, encoding/json writes %s", s, got, jsonString(t, s))
		}
	}
	// it appends to what is there
	if got := string(appendJSONString([]byte("x:"), "y")); got != `x:"y"` {
		t.Errorf("append: %q", got)
	}
}

func FuzzAppendJSONString(f *testing.F) {
	for _, s := range []string{"", "a", "\"", "\u2028", "\xff", "淚", "\x00"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if got := string(appendJSONString(nil, s)); !sameAsEncodingJSON(t, s, got) {
			t.Fatalf("appendJSONString(%q) = %s, encoding/json writes %s", s, got, jsonString(t, s))
		}
	})
}

// The bytes of every kind of event, apart from the framework: what a client of the card sees.
func TestSSEWriterEvents(t *testing.T) {
	rec := httptest.NewRecorder()
	o := newSSEWriter(rec, "chatcmpl-0123456789abcdef", 1792486800, "sim-7b-v1")
	o.begin()
	o.role()
	o.token("下淚")
	o.token("")
	o.token("a\"b\n")
	o.finish("stop")
	o.usageEvent(6, 3, 9)
	o.done()
	if err := o.flush(); err != nil {
		t.Fatal(err)
	}
	head := `data: {"id":"chatcmpl-0123456789abcdef","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":`
	want := head + `[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}` + "\n\n" +
		head + `[{"index":0,"delta":{"content":"下淚"},"finish_reason":null}]}` + "\n\n" +
		head + `[{"index":0,"delta":{"content":""},"finish_reason":null}]}` + "\n\n" +
		head + `[{"index":0,"delta":{"content":"a\"b\n"},"finish_reason":null}]}` + "\n\n" +
		head + `[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\n" +
		head + `[],"usage":{"prompt_tokens":6,"completion_tokens":3,"total_tokens":9}}` + "\n\n" +
		"data: [DONE]\n\n"
	if got := rec.Body.String(); got != want {
		t.Errorf("events:\n got %q\nwant %q", got, want)
	}
	if rec.Code != 200 || rec.Header().Get("Content-Type") != "text/event-stream" || rec.Header().Get("Cache-Control") != "no-cache" || !rec.Flushed {
		t.Errorf("status %d, headers %v, flushed %v", rec.Code, rec.Header(), rec.Flushed)
	}

	// the error event is the error object, once
	rec = httptest.NewRecorder()
	o = newSSEWriter(rec, "chatcmpl-0123456789abcdef", 1, "sim-7b-v1")
	o.begin()
	o.writeErrorEvent(&apiError{status: 500, typ: "internal_error", msg: "device failure"})
	_ = o.flush()
	if got, want := rec.Body.String(), `data: {"error":{"message":"device failure","type":"internal_error","param":null,"code":null}}`+"\n\n"; got != want {
		t.Errorf("error event %q, want %q", got, want)
	}
}

func TestErrorBodies(t *testing.T) {
	for _, c := range []struct {
		e    *apiError
		want string
	}{
		{modelNotFound("sim-7b-v2"), `{"error":{"message":"The model 'sim-7b-v2' does not exist","type":"invalid_request_error","param":"model","code":"model_not_found"}}`},
		{contextLengthExceeded(8190, 10, 8192), `{"error":{"message":"prompt_tokens + max_tokens = 8200 exceeds 8192","type":"invalid_request_error","param":"messages","code":"context_length_exceeded"}}`},
		{&apiError{status: 503, typ: "overloaded", msg: "in-flight limit reached"}, `{"error":{"message":"in-flight limit reached","type":"overloaded","param":null,"code":null}}`},
		{badRequest("temperature", `say "x"`), `{"error":{"message":"say \"x\"","type":"invalid_request_error","param":"temperature","code":null}}`},
		{tooLarge(4194304), `{"error":{"message":"the request body is larger than 4194304 bytes","type":"invalid_request_error","param":null,"code":null}}`},
		{tenantSuspended(), `{"error":{"message":"the tenant of this API key is suspended","type":"permission_error","param":null,"code":"tenant_suspended"}}`},
	} {
		if got := string(c.e.appendBody(nil)); got != c.want {
			t.Errorf("error body:\n got %s\nwant %s", got, c.want)
		}
	}
	// writeError: status, Content-Length, Retry-After on a 503 only, WWW-Authenticate on a 401 only
	for _, c := range []struct {
		e                        *apiError
		retryAfter, authenticate string
	}{
		{&apiError{status: 503, typ: "overloaded", msg: "x"}, "1", ""},
		{&apiError{status: 500, typ: "internal_error", msg: "x"}, "", ""},
		{badRequest("", "x"), "", ""},
		{modelNotFound("x"), "", ""},
		{tooLarge(1), "", ""},
		{invalidAPIKey(), "", "Bearer"},
		{tenantSuspended(), "", ""},
	} {
		rec := httptest.NewRecorder()
		writeError(rec, c.e)
		if rec.Code != c.e.status || rec.Header().Get("Retry-After") != c.retryAfter || rec.Header().Get("WWW-Authenticate") != c.authenticate ||
			rec.Header().Get("Content-Type") != "application/json" {
			t.Errorf("status %d: %d %v", c.e.status, rec.Code, rec.Header())
		}
		if rec.Header().Get("Content-Length") != strconv.Itoa(rec.Body.Len()) {
			t.Errorf("Content-Length %q for %d bytes", rec.Header().Get("Content-Length"), rec.Body.Len())
		}
	}
}
