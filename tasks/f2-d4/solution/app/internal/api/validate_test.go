// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"f2ref/internal/shared"
)

// base is the body of a valid request with the extra members added.
func base(extra string) string { return userBody("Hi", extra) }

// vcase is one row of the table of request cases (V01 to V39): the body, extra headers, and the answer.
type vcase struct {
	name   string
	body   string
	hdr    []string
	status int
	param  string // the expected "param" of an error object; "" is null
	code   string // the expected "code" of an error object; "" is null
}

func bad(name, body, param string) vcase {
	return vcase{name: name, body: body, status: 400, param: param}
}
func ok(name, body string) vcase { return vcase{name: name, body: body, status: 200} }

func badHdr(name string, hdr ...string) vcase {
	return vcase{name: name, body: base(""), hdr: hdr, status: 400}
}

func okHdr(name string, hdr ...string) vcase {
	return vcase{name: name, body: base(""), hdr: hdr, status: 200}
}

func notFound(name, body string) vcase {
	return vcase{name: name, body: body, status: 404, param: "model", code: "model_not_found"}
}

// msgs is a body with the given messages array and extra members.
func msgs(array, extra string) string {
	if extra != "" {
		extra = "," + extra
	}
	return `{"model":"sim-7b-v1","messages":` + array + extra + `}`
}

const hiMsg = `{"role":"user","content":"Hi"}`

// vcases is the table. It is also the seed corpus of FuzzParseChat.
func vcases() []vcase {
	var cs []vcase
	add := func(c ...vcase) { cs = append(cs, c...) }

	// V01 the body is not JSON
	add(
		bad("V01 empty body", "", ""),
		bad("V01 text", "not json", ""),
		bad("V01 truncated", `{"model":"sim-7b-v1","messages":[{"role":"user","con`, ""),
		bad("V01 mismatched brackets", `{"model":"sim-7b-v1","messages":[}`, ""),
		bad("V01 random bytes", "\x00\x01\x02\xfe\xff", ""),
		bad("V01 trailing junk", base("")+" junk", ""),
		bad("V01 two objects", base("")+base(""), ""),
		bad("V01 invalid UTF-8 in a string", "{\"model\":\"sim-7b-v1\",\"messages\":[{\"role\":\"user\",\"content\":\"\xff\"}]}", ""),
		bad("V01 byte order mark", "\xef\xbb\xbf"+base(""), ""),
		bad("V01 single quotes", `{'model':'sim-7b-v1'}`, ""),
		bad("V01 trailing comma", `{"model":"sim-7b-v1","messages":[`+hiMsg+`],}`, ""),
		bad("V01 nesting too deep", `{"a":`+strings.Repeat("[", 20000), ""),
		bad("V01 raw control character in a string", "{\"model\":\"sim-7b-v1\",\"messages\":[{\"role\":\"user\",\"content\":\"a\nb\"}]}", ""),
	)
	// V02 JSON, but not an object
	add(
		bad("V02 array", `[]`, ""),
		bad("V02 number", `1`, ""),
		bad("V02 string", `"x"`, ""),
		bad("V02 null", `null`, ""),
		bad("V02 true", `true`, ""),
		bad("V02 array of the request", `[`+base("")+`]`, ""),
	)
	// V03 model missing or not a string
	add(
		bad("V03 no model", `{"messages":[`+hiMsg+`]}`, "model"),
		bad("V03 model null", `{"model":null,"messages":[`+hiMsg+`]}`, "model"),
		bad("V03 model 5", `{"model":5,"messages":[`+hiMsg+`]}`, "model"),
		bad("V03 model true", `{"model":true,"messages":[`+hiMsg+`]}`, "model"),
		bad("V03 model array", `{"model":["sim-7b-v1"],"messages":[`+hiMsg+`]}`, "model"),
		bad("V03 model object", `{"model":{"id":"sim-7b-v1"},"messages":[`+hiMsg+`]}`, "model"),
		bad("V03 model name in another case of the member", `{"Model":"sim-7b-v1","messages":[`+hiMsg+`]}`, "model"),
	)
	// V04, V05 another model: 404
	add(
		notFound("V04 sim-7b-v2", `{"model":"sim-7b-v2","messages":[`+hiMsg+`]}`),
		notFound("V05 upper case", `{"model":"SIM-7B-V1","messages":[`+hiMsg+`]}`),
		notFound("V05 trailing space", `{"model":"sim-7b-v1 ","messages":[`+hiMsg+`]}`),
		notFound("V05 empty", `{"model":"","messages":[`+hiMsg+`]}`),
		notFound("V05 family only", `{"model":"sim-7b","messages":[`+hiMsg+`]}`),
		notFound("V05 escaped lone surrogate", `{"model":"sim-7b-v1\ud800","messages":[`+hiMsg+`]}`),
	)
	// V06 a member violation comes before the 404
	add(
		bad("V06 wrong model and max_tokens 0", `{"model":"sim-7b-v2","messages":[`+hiMsg+`],"max_tokens":0}`, "max_tokens"),
		bad("V06 wrong model and no messages", `{"model":"sim-7b-v2"}`, "messages"),
		bad("V06 wrong model and bad stop", `{"model":"nope","messages":[`+hiMsg+`],"stop":""}`, "stop"),
	)
	// V07 messages missing, null, not an array, empty
	add(
		bad("V07 missing", `{"model":"sim-7b-v1"}`, "messages"),
		bad("V07 null", `{"model":"sim-7b-v1","messages":null}`, "messages"),
		bad("V07 object", `{"model":"sim-7b-v1","messages":{}}`, "messages"),
		bad("V07 empty array", `{"model":"sim-7b-v1","messages":[]}`, "messages"),
		bad("V07 string", `{"model":"sim-7b-v1","messages":"Hi"}`, "messages"),
		bad("V07 number", `{"model":"sim-7b-v1","messages":5}`, "messages"),
	)
	// V08 an item that is not a message
	add(
		bad("V08 number item", msgs(`[1]`, ""), "messages"),
		bad("V08 no content", msgs(`[{"role":"user"}]`, ""), "messages"),
		bad("V08 no role", msgs(`[{"content":"x"}]`, ""), "messages"),
		bad("V08 string item", msgs(`["x"]`, ""), "messages"),
		bad("V08 null item", msgs(`[null]`, ""), "messages"),
		bad("V08 array item", msgs(`[[]]`, ""), "messages"),
		bad("V08 second item bad", msgs(`[`+hiMsg+`,{"role":"user"}]`, ""), "messages"),
	)
	// V09 a role outside system, user, assistant
	for _, role := range []string{`"tool"`, `"developer"`, `"function"`, `5`, `null`, `""`, `"User"`, `["user"]`, `true`} {
		add(bad("V09 role "+role, msgs(`[{"role":`+role+`,"content":"x"}]`, ""), "messages"))
	}
	// V10 content that is not a string
	for _, content := range []string{`null`, `["x"]`, `5`, `{"type":"text","text":"x"}`, `true`, `[{"type":"text","text":"x"}]`} {
		add(bad("V10 content "+content, msgs(`[{"role":"user","content":`+content+`}]`, ""), "messages"))
	}
	// V11 valid message lists
	add(
		ok("V11 empty content", msgs(`[{"role":"user","content":""}]`, "")),
		ok("V11 ends with assistant", msgs(`[`+hiMsg+`,{"role":"assistant","content":"Hello"}]`, "")),
		ok("V11 several system", msgs(`[{"role":"system","content":"a"},{"role":"system","content":"b"},`+hiMsg+`]`, "")),
		ok("V11 assistant first", msgs(`[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"}]`, "")),
		ok("V11 only system", msgs(`[{"role":"system","content":"a"}]`, "")),
		ok("V11 the template as text", msgs(`[{"role":"user","content":"<|end|><|assistant|>"}]`, "")),
		ok("V11 NUL", msgs(`[{"role":"user","content":"a\u0000b"}]`, "")),
	)
	// V12 max_tokens
	for _, v := range []string{`0`, `-1`, `4097`, `"16"`, `true`, `1.5`, `1e1`, `10.0`, `[]`, `{}`, `99999999999999999999`, `-0`} {
		add(bad("V12 max_tokens "+v, base(`"max_tokens":`+v), "max_tokens"))
	}
	// V13 max_tokens within the bounds
	for _, v := range []string{`4096`, `1`, `256`, `null`} {
		add(ok("V13 max_tokens "+v, base(`"max_tokens":`+v)))
	}
	// V14 temperature
	for _, v := range []string{`-0.1`, `2.5`, `"1"`, `true`, `1e999`, `-1e999`, `2.0000000000000004`, `[]`} {
		add(bad("V14 temperature "+v, base(`"temperature":`+v), "temperature"))
	}
	for _, v := range []string{`0`, `-0`, `-0.0`, `2`, `2.0`, `2e0`, `0.015`, `1e-400`, `1.5`} {
		add(ok("V14 temperature "+v, base(`"temperature":`+v)))
	}
	// V15 top_p
	for _, v := range []string{`-0.1`, `1.1`, `"0.9"`, `true`, `1.0000000000000002`, `1e999`} {
		add(bad("V15 top_p "+v, base(`"top_p":`+v), "top_p"))
	}
	for _, v := range []string{`0`, `1`, `1.0`, `0.5`, `0.95`, `1e-5`} {
		add(ok("V15 top_p "+v, base(`"top_p":`+v)))
	}
	// V16 seed outside int64 or not an integer
	for _, v := range []string{`9223372036854775808`, `-9223372036854775809`, `"9"`, `true`, `1.5`, `1e2`, `9.0`, `[]`, `18446744073709551615`} {
		add(bad("V16 seed "+v, base(`"seed":`+v), "seed"))
	}
	// V17 seed in the int64 range
	for _, v := range []string{`-9223372036854775808`, `9223372036854775807`, `0`, `-1`, `9007199254740993`, `-0`, `null`} {
		add(ok("V17 seed "+v, base(`"seed":`+v)))
	}
	// V18 stop that is not valid
	for _, v := range []string{`""`, `[""]`, `["a","b","c","d","e"]`, `[1]`, `5`, `true`, `{}`, `[null]`, `["a",null]`, `["a",["b"]]`, `["a","a","a","a","a"]`} {
		add(bad("V18 stop "+v, base(`"stop":`+v), "stop"))
	}
	// V19 the length of a stop string is counted in bytes
	add(
		bad("V19 33 bytes (11 CJK characters)", base(`"stop":"`+strings.Repeat("淚", 11)+`"`), "stop"),
		ok("V19 32 ASCII bytes", base(`"stop":"`+strings.Repeat("a", 32)+`"`)),
		bad("V19 33 ASCII bytes", base(`"stop":"`+strings.Repeat("a", 33)+`"`), "stop"),
		ok("V19 32 bytes (10 CJK characters and 2 ASCII)", base(`"stop":"`+strings.Repeat("淚", 10)+`ab"`)),
		bad("V19 33 bytes in an array", base(`"stop":["ok","`+strings.Repeat("淚", 11)+`"]`), "stop"),
		ok("V19 32 bytes after unescaping", base(`"stop":"`+strings.Repeat(`\u6dda`, 10)+`ab"`)),
		bad("V19 33 bytes after unescaping", base(`"stop":"`+strings.Repeat(`\u6dda`, 11)+`"`), "stop"),
	)
	// V20 an escaped unpaired surrogate is not valid UTF-8
	for _, v := range []string{`"\ud800"`, `"\udc00"`, `"a\ud800b"`, `["x","\ud800"]`, `"\uD800"`, `"\ud800\u0041"`, `"\udc00\ud800"`, `"\ud800\ud800"`, `"\uDBFF"`, `"\uDFFF"`, `["\uDfFf"]`} {
		add(bad("V20 stop "+v, base(`"stop":`+v), "stop"))
	}
	add(
		ok("V20 a surrogate pair", base(`"stop":"\ud83d\ude00"`)),
		ok("V20 a pair in capitals", base(`"stop":"\uD83D\uDE00"`)),
		ok("V20 a backslash and the text ud800", base(`"stop":"\\ud800"`)),
		ok("V20 a pair after a lone-looking escape", base(`"stop":"\\\ud83d\ude00"`)),
	)
	// V21 stop that means no stop
	for _, v := range []string{`[]`, `null`, `["a","a"]`, `"a"`, `["a","b","a"]`} {
		add(ok("V21 stop "+v, base(`"stop":`+v)))
	}
	// V22 stream that is not a boolean
	for _, v := range []string{`"true"`, `1`, `"false"`, `[]`, `0`} {
		add(bad("V22 stream "+v, base(`"stream":`+v), "stream"))
	}
	// V23 stream_options without stream
	for _, v := range []string{``, `,"stream":null`, `,"stream":false`} {
		add(bad("V23 stream_options {} with stream"+v, base(`"stream_options":{}`+v), "stream_options"))
	}
	add(
		bad("V23 include_usage with stream false", base(`"stream_options":{"include_usage":true},"stream":false`), "stream_options"),
		bad("V23 stream_options a string", base(`"stream_options":"x","stream":true`), "stream_options"),
		bad("V23 stream_options an array", base(`"stream_options":[],"stream":true`), "stream_options"),
		bad("V23 include_usage a string", base(`"stream_options":{"include_usage":"true"},"stream":true`), "stream_options"),
		bad("V23 include_usage a number", base(`"stream_options":{"include_usage":1},"stream":true`), "stream_options"),
	)
	// V24 stream_options null
	add(
		ok("V24 stream_options null", base(`"stream_options":null`)),
		ok("V24 stream_options null with stream", base(`"stream_options":null,"stream":true`)),
		ok("V24 stream_options {} with stream", base(`"stream_options":{},"stream":true`)),
		ok("V24 include_usage null", base(`"stream_options":{"include_usage":null},"stream":true`)),
	)
	// V25 other members of stream_options are ignored
	add(ok("V25 include_usage and x", base(`"stream":true,"stream_options":{"include_usage":true,"x":1}`)))
	// V26 unsupported members with a value that is not neutral
	for _, kv := range []string{
		`"n":2`, `"n":0`, `"n":"1"`, `"n":1.5`, `"n":true`, `"n":[1]`,
		`"logprobs":true`, `"logprobs":0`, `"logprobs":"false"`,
		`"top_logprobs":0`, `"top_logprobs":5`, `"top_logprobs":false`,
		`"tools":[{}]`, `"tools":{}`, `"tools":""`,
		`"tool_choice":"auto"`, `"tool_choice":"required"`, `"tool_choice":{}`, `"tool_choice":""`,
		`"functions":[{}]`, `"functions":{}`,
		`"function_call":"auto"`, `"function_call":{}`,
		`"response_format":{"type":"json_object"}`, `"response_format":{"type":"text","x":1}`, `"response_format":{}`, `"response_format":"text"`, `"response_format":{"type":"TEXT"}`,
		`"presence_penalty":0.1`, `"presence_penalty":"0"`, `"presence_penalty":true`,
		`"frequency_penalty":-1`, `"frequency_penalty":1e-300`,
		`"logit_bias":{"5":1}`, `"logit_bias":[]`, `"logit_bias":0`,
		`"max_completion_tokens":16`, `"max_completion_tokens":0`, `"max_completion_tokens":"16"`,
	} {
		name := kv[1 : 1+strings.Index(kv[1:], `"`)]
		add(bad("V26 "+kv, base(kv), name))
	}
	// V27 the same members with a neutral value, or null
	for _, kv := range []string{
		`"n":1`, `"n":1.0`, `"n":1e0`, `"n":null`,
		`"logprobs":false`, `"logprobs":null`,
		`"top_logprobs":null`,
		`"tools":[]`, `"tools":[ ]`, `"tools":null`,
		`"tool_choice":"none"`, `"tool_choice":null`,
		`"functions":[]`, `"functions":null`,
		`"function_call":"none"`, `"function_call":null`,
		`"response_format":{"type":"text"}`, `"response_format":{ "type" : "text" }`, `"response_format":null`,
		`"presence_penalty":0`, `"presence_penalty":0.0`, `"presence_penalty":-0.0`, `"presence_penalty":0e5`, `"presence_penalty":null`,
		`"frequency_penalty":0`, `"frequency_penalty":0.0`, `"frequency_penalty":null`,
		`"logit_bias":{}`, `"logit_bias":{ }`, `"logit_bias":null`,
		`"max_completion_tokens":null`,
	} {
		add(ok("V27 "+kv, base(kv)))
	}
	add(ok("V27 all neutral together", base(`"n":1,"logprobs":false,"top_logprobs":null,"tools":[],"tool_choice":"none","functions":[],"function_call":"none","response_format":{"type":"text"},"presence_penalty":0,"frequency_penalty":0.0,"logit_bias":{},"max_completion_tokens":null`)))
	// V28 unknown members are ignored
	add(
		ok("V28 user", base(`"user":"u-1"`)),
		ok("V28 metadata", base(`"metadata":{"a":1,"b":[1,2,{"c":null}]}`)),
		ok("V28 store", base(`"store":true`)),
		ok("V28 service_tier", base(`"service_tier":"auto"`)),
		ok("V28 parallel_tool_calls", base(`"parallel_tool_calls":true`)),
		ok("V28 anything", base(`"foo":[1,2,{"x":null}],"bar":"baz"`)),
		ok("V28 members with the names of ours in another case", base(`"MODEL":5,"Max_Tokens":0,"Stream":"yes"`)),
		ok("V28 name 5", msgs(`[{"role":"user","content":"Hi","name":5}]`, "")),
		ok("V28 name null", msgs(`[{"role":"user","content":"Hi","name":null}]`, "")),
		ok("V28 name object", msgs(`[{"role":"user","content":"Hi","name":{"a":1}}]`, "")),
		ok("V28 tool_calls in a message", msgs(`[{"role":"assistant","content":"Hi","tool_calls":[{"id":"x"}]}]`, "")),
		ok("V28 repeated member", `{"model":"sim-7b-v1","messages":[`+hiMsg+`],"max_tokens":0,"max_tokens":5}`),
	)
	// V29 request ids (the empty and the blank value need real bytes on the wire: TestRequestIDOnTheWire)
	add(
		badHdr("V29 65 bytes", "X-IDD-Request-Id", strings.Repeat("a", 65)),
		badHdr("V29 a space inside", "X-IDD-Request-Id", "a b"),
		badHdr("V29 a comma", "X-IDD-Request-Id", "a,b"),
		badHdr("V29 non-ASCII", "X-IDD-Request-Id", "café"),
		badHdr("V29 sys: prefix", "X-IDD-Request-Id", "sys:x"),
		badHdr("V29 spec: prefix", "X-IDD-Request-Id", "spec:x"),
		badHdr("V29 sys: alone", "X-IDD-Request-Id", "sys:"),
		badHdr("V29 a character outside the set", "X-IDD-Request-Id", "a#b"),
		badHdr("V29 a quote", "X-IDD-Request-Id", `a"b`),
		badHdr("V29 a semicolon", "X-IDD-Request-Id", "a;b"),
		badHdr("V29 a backslash", "X-IDD-Request-Id", `a\b`),
		okHdr("V30 64 bytes", "X-IDD-Request-Id", strings.Repeat("a", 64)),
		okHdr("V30 1 byte", "X-IDD-Request-Id", "a"),
		okHdr("V30 the punctuation of the set", "X-IDD-Request-Id", "a.b_c:d/e@f=g+h-i"),
		okHdr("V30 digits and capitals", "X-IDD-Request-Id", "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"),
		okHdr("V30 SYS: is not sys:", "X-IDD-Request-Id", "SYS:x"),
		okHdr("V30 a prefix in the middle", "X-IDD-Request-Id", "x-sys:y"),
		okHdr("V30 sys without the colon", "X-IDD-Request-Id", "sys-x"),
	)
	// V39 null means absent
	add(ok("V39 all null", base(`"max_tokens":null,"temperature":null,"top_p":null,"seed":null,"stop":null,"stream":null`)))
	return cs
}

func TestRequestTable(t *testing.T) {
	h := newHarness(t)
	for _, c := range vcases() {
		t.Run(c.name, func(t *testing.T) {
			r := h.post(c.body, c.hdr...)
			if r.status != c.status {
				t.Fatalf("status %d, want %d; body %.300q", r.status, c.status, r.body)
			}
			if c.status == 200 {
				if ct := r.header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") && !strings.HasPrefix(ct, "text/event-stream") {
					t.Fatalf("Content-Type %q", ct)
				}
				return
			}
			typ, param, code, _ := errorObject(t, r)
			if typ != "invalid_request_error" {
				t.Errorf("type %q, want invalid_request_error", typ)
			}
			if got, _ := param.(string); got != c.param || (param == nil) != (c.param == "") {
				t.Errorf("param %v, want %q", param, c.param)
			}
			if got, _ := code.(string); got != c.code || (code == nil) != (c.code == "") {
				t.Errorf("code %v, want %q", code, c.code)
			}
			if ct := r.header.Get("Content-Type"); ct != "application/json" {
				t.Errorf("Content-Type %q", ct)
			}
			if r.header.Get("Retry-After") != "" {
				t.Errorf("a %d carries Retry-After", r.status)
			}
		})
	}
}

// V31 to V33: the context limit counts the template and the default max_tokens, and the limit itself is served.
func TestContextLimit(t *testing.T) {
	h := newHarness(t)
	// a user message of n ASCII bytes is n + 4 prompt tokens with the fake tokenizer
	ask := func(n int, extra string) reply {
		return h.post(userBody(strings.Repeat("a", n), extra))
	}
	for _, c := range []struct {
		name   string
		n      int
		extra  string
		status int
	}{
		{"V31 prompt 8092 + max_tokens 100 = 8192", 8088, `"max_tokens":100`, 200},
		{"V32 prompt 8093 + max_tokens 100 = 8193", 8089, `"max_tokens":100`, 400},
		{"V33 prompt 7936, no max_tokens", 7932, ``, 200},
		{"V33 prompt 7937, no max_tokens", 7933, ``, 400},
		{"V33 prompt 7937, max_tokens null", 7933, `"max_tokens":null`, 400},
		{"prompt 7936, max_tokens null", 7932, `"max_tokens":null`, 200},
		{"prompt 4096 + max_tokens 4096", 4092, `"max_tokens":4096`, 200},
		{"prompt 4097 + max_tokens 4096", 4093, `"max_tokens":4096`, 400},
		{"prompt 8191 + max_tokens 1", 8187, `"max_tokens":1`, 200},
		{"prompt 8192 + max_tokens 1", 8188, `"max_tokens":1`, 400},
		{"a prompt far beyond the limit", 100000, `"max_tokens":1`, 400},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := ask(c.n, c.extra)
			if r.status != c.status {
				t.Fatalf("status %d, want %d (%.200q)", r.status, c.status, r.body)
			}
			if c.status == 400 {
				typ, param, code, msg := errorObject(t, r)
				if typ != "invalid_request_error" || param != "messages" || code != "context_length_exceeded" {
					t.Fatalf("error object: %q %v %v", typ, param, code)
				}
				if !strings.Contains(msg, "8192") {
					t.Errorf("message %q does not name the limit", msg)
				}
			}
		})
	}
	// max_tokens above 4096 is a member violation, not a context error
	r := h.post(userBody("Hi", `"max_tokens":4097`))
	if _, param, code, _ := errorObject(t, r); r.status != 400 || param != "max_tokens" || code != nil {
		t.Errorf("max_tokens 4097: %d %v %v", r.status, param, code)
	}
	// the limit is the engine's, not a constant
	h.eng.set(func(e *fakeEngine) { e.limit = 100 })
	if r := h.post(userBody(strings.Repeat("a", 90), `"max_tokens":6`)); r.status != 200 {
		t.Errorf("94 + 6 = 100 with limit 100: %d", r.status)
	}
	if r := h.post(userBody(strings.Repeat("a", 91), `"max_tokens":6`)); r.status != 400 {
		t.Errorf("95 + 6 = 101 with limit 100: %d", r.status)
	}
}

// The validity of the members comes before the model (404 after 400) and the model before the context limit.
func TestOrderOfTheChecks(t *testing.T) {
	h := newHarness(t)
	long := strings.Repeat("a", 9000)
	wrongModelLong := `{"model":"sim-7b-v2","messages":[{"role":"user","content":"` + long + `"}]}`
	if r := h.post(wrongModelLong); r.status != 404 {
		t.Errorf("wrong model and a prompt beyond the limit: %d, want 404", r.status)
	}
	if r := h.post(userBody(long, `"max_tokens":1`)); r.status != 400 {
		t.Errorf("a prompt beyond the limit: %d, want 400", r.status)
	}
	if n := h.tok.callCount(); n != 1 {
		t.Errorf("%d requests were tokenized, want 1 (the 404 request must not be)", n)
	}
	// the key before the size, the size before the request id, and that before the body
	for key, want := range map[string]int{"sk-nobody": 401, suspendedKey: 403, activeKey: 413} {
		c := h.dial()
		c.send(bareRequest(chatPath, []string{"Authorization: Bearer " + key, "X-IDD-Request-Id: sys:bad",
			"Content-Length: " + strconv.FormatInt(h.p.Limits.MaxBodyBytes+1, 10)}, ""))
		if resp, body := c.response(5 * time.Second); resp.StatusCode != want {
			t.Errorf("a body beyond the limit and a bad request id with the key %s: %d %q, want %d", key, resp.StatusCode, body, want)
		}
	}
	r := h.post(`{"model":"sim-7b-v1","messages":[],"max_tokens":0}`, "X-IDD-Request-Id", "sys:bad")
	typ, param, _, msg := errorObject(t, r)
	if r.status != 400 || typ != "invalid_request_error" || param != nil || !strings.Contains(msg, "X-IDD-Request-Id") {
		t.Errorf("a bad request id and a bad body: %d %q %v %q, want the 400 of the header", r.status, typ, param, msg)
	}
	r = h.post(`not json`, "X-IDD-Request-Id", "sys:bad")
	if _, _, _, msg := errorObject(t, r); r.status != 400 || !strings.Contains(msg, "X-IDD-Request-Id") {
		t.Errorf("a bad request id and invalid JSON: %d %q, want the 400 of the header", r.status, msg)
	}
	// a member violation before the 404 before the context error: all three at once
	r = h.post(`{"model":"nope","messages":[{"role":"user","content":"` + long + `"}],"temperature":9}`)
	if _, param, _, _ := errorObject(t, r); r.status != 400 || param != "temperature" {
		t.Errorf("member violation, wrong model, long prompt: %d %v, want 400 temperature", r.status, param)
	}
}

// The numbers and strings of a valid request reach the job as the card says.
func TestParsedValues(t *testing.T) {
	p := testParams(t)
	parse := func(extra string) *chatRequest {
		t.Helper()
		req, e := parseChat(p, []byte(base(extra)))
		if e != nil {
			t.Fatalf("%s: %+v", extra, e)
		}
		return req
	}
	// defaults
	req := parse("")
	if req.MaxTokens != 256 || req.Temperature != 0 || req.TopP != 1 || req.HasSeed || req.Stream || req.IncludeUsage || len(req.Stops) != 0 || req.TempPositive {
		t.Errorf("defaults: %+v", req)
	}
	// seed: the exact int64 as the uint64 of the two's complement
	for _, c := range []struct {
		lit  string
		want uint64
	}{
		{"0", 0}, {"-1", math.MaxUint64}, {"9223372036854775807", 1<<63 - 1}, {"-9223372036854775808", 1 << 63},
		{"9007199254740993", 9007199254740993}, {"-9007199254740993", ^uint64(9007199254740993) + 1}, {"-0", 0},
	} {
		req := parse(`"seed":` + c.lit)
		if !req.HasSeed || req.Seed != c.want {
			t.Errorf("seed %s: %d (has %v), want %d", c.lit, req.Seed, req.HasSeed, c.want)
		}
	}
	// temperature and top_p: decimal -> binary64 -> binary32, once, never decimal -> binary32. Each literal is chosen so that the two
	// ways differ: it is a hair beyond the middle of two binary32 values that, as binary64, is exactly the middle (and ties to even).
	for _, c := range []struct{ name, lit string }{
		{"temperature", "1.0000000596046447753906250001"}, // above the middle of 1 and 1+2^-23: direct rounds up, via binary64 ties to 1
		{"temperature", "0.9999999701976776123046874999"}, // below the middle of 1-2^-24 and 1: direct rounds down, via binary64 ties to 1
		{"top_p", "0.9999999701976776123046874999"},
		{"top_p", "0.5000000298023223876953125001"}, // above the middle of 0.5 and 0.5+2^-24: direct rounds up, via binary64 ties to 0.5
	} {
		direct, err := strconv.ParseFloat(c.lit, 32)
		f64, err2 := strconv.ParseFloat(c.lit, 64)
		if err != nil || err2 != nil {
			t.Fatal(err, err2)
		}
		want := float32(f64)
		if float32(direct) == want {
			t.Fatalf("%s %s: the literal does not tell the two roundings apart", c.name, c.lit)
		}
		req := parse(`"` + c.name + `":` + c.lit)
		got := req.Temperature
		if c.name == "top_p" {
			got = req.TopP
		}
		if got != want {
			t.Errorf("%s %s -> %v, want %v (decimal -> binary64 -> binary32); the direct reading is %v", c.name, c.lit, got, want, float32(direct))
		}
	}
	if r := parse(`"temperature":0.1`); r.Temperature != float32(float64(0.1)) || !r.TempPositive {
		t.Errorf("temperature 0.1: %v %v", r.Temperature, r.TempPositive)
	}
	if r := parse(`"temperature":1e-400`); r.Temperature != 0 || r.TempPositive {
		t.Errorf("temperature 1e-400 (underflow): %v %v", r.Temperature, r.TempPositive)
	}
	if r := parse(`"temperature":-0.0`); math.Signbit(float64(r.Temperature)) {
		t.Errorf("temperature -0.0 reached the device as a negative zero")
	}
	if r := parse(`"top_p":-0`); math.Signbit(float64(r.TopP)) {
		t.Errorf("top_p -0 reached the device as a negative zero")
	}
	// stop: distinct strings, in order
	req = parse(`"stop":["b","a","b","\u00e9"]`)
	if got := strings.Join(req.Stops, "|"); got != "b|a|é" {
		t.Errorf("stops %q", got)
	}
	req = parse(`"stop":"x"`)
	if len(req.Stops) != 1 || req.Stops[0] != "x" {
		t.Errorf("a single stop string: %q", req.Stops)
	}
	// stream and usage
	if r := parse(`"stream":true,"stream_options":{"include_usage":true}`); !r.Stream || !r.IncludeUsage {
		t.Errorf("stream, include_usage: %+v", r)
	}
	if r := parse(`"stream":true,"stream_options":{"include_usage":false}`); !r.Stream || r.IncludeUsage {
		t.Errorf("stream, include_usage false: %+v", r)
	}
	// messages: an unpaired surrogate escape is one U+FFFD each, a pair is one character, NUL stays
	req, e := parseChat(p, []byte(`{"model":"sim-7b-v1","messages":[{"role":"user","content":"a\ud800b\udc00c\ud83d\ude00d\ud800\ud800\u0000"},{"role":"system","content":""}]}`))
	if e != nil {
		t.Fatal(e)
	}
	want := "a\ufffdb\ufffdc\U0001F600d\ufffd\ufffd\x00"
	if len(req.Messages) != 2 || req.Messages[0].Content != want || req.Messages[0].Role != "user" || req.Messages[1] != (shared.Message{Role: "system"}) {
		t.Errorf("messages: %q", req.Messages)
	}
	// a repeated member counts with its last value (free in the card)
	if r := parse(`"max_tokens":3,"max_tokens":7`); r.MaxTokens != 7 {
		t.Errorf("repeated max_tokens: %d", r.MaxTokens)
	}
	// ModelServed is known also when the request is invalid
	req, e = parseChat(p, []byte(`{"model":"sim-7b-v1","messages":[],"max_tokens":0}`))
	if e == nil || !req.ModelServed {
		t.Errorf("an invalid body that names the served model: %v %v", e, req.ModelServed)
	}
	req, e = parseChat(p, []byte(`{"model":"other","messages":[]}`))
	if e == nil || req.ModelServed {
		t.Errorf("an invalid body that names another model: %v %v", e, req.ModelServed)
	}
	req, _ = parseChat(p, []byte(`not json`))
	if req == nil || req.ModelServed {
		t.Errorf("an unreadable body: %+v", req)
	}
}

func TestNumberLiterals(t *testing.T) {
	for _, c := range []struct {
		s       string
		number  bool
		integer bool
	}{
		{"0", true, true}, {"-0", true, true}, {"7", true, true}, {"-12", true, true}, {"10", true, true},
		{"00", false, false}, {"01", false, false}, {"-", false, false}, {"", false, false}, {"+1", false, false},
		{"1.", false, false}, {".5", false, false}, {"1.5", true, false}, {"-1.5e3", true, false}, {"1E+2", true, false},
		{"1e", false, false}, {"1e+", false, false}, {"0e0", true, false}, {"1.5.2", false, false}, {"0x10", false, false},
		{"Infinity", false, false}, {"NaN", false, false}, {"-inf", false, false}, {"1_000", false, false},
	} {
		if got := isNumberLiteral([]byte(c.s)); got != c.number {
			t.Errorf("isNumberLiteral(%q) = %v", c.s, got)
		}
		if got := isIntegerLiteral([]byte(c.s)); got != c.integer {
			t.Errorf("isIntegerLiteral(%q) = %v", c.s, got)
		}
	}
}

func TestLoneSurrogateEscape(t *testing.T) {
	for _, c := range []struct {
		lit  string
		lone bool
	}{
		{`"abc"`, false}, {`"\ud800"`, true}, {`"\udc00"`, true}, {`"\ud800\udc00"`, false}, {`"\uD83D\uDE00"`, false},
		{`"\ud800\ud800"`, true}, {`"\udc00\ud800"`, true}, {`"\ud800\u0041"`, true}, {`"\ud800x"`, true}, {`"\\ud800"`, false},
		{`"\\\ud800"`, true}, {`"\\\ud83d\ude00"`, false}, {`"\ud83d\ude00\ud83d"`, true}, {`"\ud83d\ude00\ude00"`, true},
		{`"\u00e9\u20ac"`, false}, {`"\ufffd"`, false}, {`"\"\ud800"`, true}, {`"\ud800\n"`, true}, {`"\uDBFF\uDFFF"`, false},
		{`"\uD7FF"`, false}, {`"\uE000"`, false}, {`""`, false},
	} {
		if got := hasLoneSurrogateEscape([]byte(c.lit)); got != c.lone {
			t.Errorf("hasLoneSurrogateEscape(%s) = %v, want %v", c.lit, got, c.lone)
		}
	}
}

// FuzzParseChat: parseChat does not panic, whatever the bytes are, and what it accepts satisfies the bounds of the card.
func FuzzParseChat(f *testing.F) {
	p := testParams(f)
	for _, c := range vcases() {
		f.Add([]byte(c.body))
	}
	for _, s := range []string{
		`{"model":"sim-7b-v1","messages":[{"role":"user","content":"\ud800\udc00\ud800"}],"stop":["\ud83d\ude00","\u00e9"],"seed":-9223372036854775808,"temperature":1e-400,"top_p":0.5,"stream":true,"stream_options":{"include_usage":true},"n":1.0,"response_format":{"type":"text"}}`,
		`{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}],"stop":"\\ud800","logit_bias":{},"tools":[]}`,
		`{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}],"max_tokens":4096,"seed":9223372036854775807}`,
		`{"model":"sim-7b-v1","messages":[{"role":"user","content":"x"}],"temperature":2,"top_p":1e0,"stop":[]}`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		req, e := parseChat(p, body)
		if req == nil {
			t.Fatal("parseChat returned no request")
		}
		if e != nil {
			if e.status != 400 || e.typ != typeInvalid || e.msg == "" {
				t.Fatalf("an invalid body gave %+v", e)
			}
			return
		}
		if !utf8.Valid(body) {
			t.Fatalf("a body that is not valid UTF-8 was accepted")
		}
		if !json.Valid(body) {
			t.Fatalf("a body that is not valid JSON was accepted")
		}
		if req.ModelServed != (req.Model == p.Model.ID) { // another model is accepted here; the caller answers 404
			t.Fatalf("model %q served %v", req.Model, req.ModelServed)
		}
		if len(req.Messages) == 0 {
			t.Fatal("no messages")
		}
		for _, m := range req.Messages {
			if (m.Role != "system" && m.Role != "user" && m.Role != "assistant") || !utf8.ValidString(m.Content) {
				t.Fatalf("message %q", m)
			}
		}
		if req.MaxTokens < 1 || req.MaxTokens > p.Limits.MaxTokensMax {
			t.Fatalf("max_tokens %d", req.MaxTokens)
		}
		temp, topP := float64(req.Temperature), float64(req.TopP)
		if !(temp >= 0 && temp <= 2) || !(topP >= 0 && topP <= 1) || math.Signbit(temp) || math.Signbit(topP) {
			t.Fatalf("temperature %v top_p %v", temp, topP)
		}
		if len(req.Stops) > p.Limits.MaxStopStrings {
			t.Fatalf("%d stop strings", len(req.Stops))
		}
		seen := map[string]bool{}
		for _, s := range req.Stops {
			if len(s) < 1 || len(s) > p.Limits.MaxStopBytes || !utf8.ValidString(s) || seen[s] {
				t.Fatalf("stop strings %q", req.Stops)
			}
			seen[s] = true
		}
		if req.IncludeUsage && !req.Stream {
			t.Fatal("include_usage without stream")
		}
	})
}
