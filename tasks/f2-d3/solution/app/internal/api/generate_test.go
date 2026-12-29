// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"math/rand/v2"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"f2ref/internal/shared"
)

// A second check of parseChat that does not parse anything itself: bodies are built from pools of member values whose validity is
// known by construction (it is read off Sections 3 to 3.3 of the card, not off validate.go), in random order, with random
// whitespace, unknown members and unsupported members; parseChat must accept exactly the bodies that were built from valid values
// only, and must read what the values mean.

// val is one value of a member: its JSON text, whether it is valid, and what it means for the request.
type val struct {
	lit string
	ok  bool
	set func(*chatRequest)
}

func okv(lit string, set func(*chatRequest)) val { return val{lit: lit, ok: true, set: set} }
func badv(lit string) val                        { return val{lit: lit} }
func nop(*chatRequest)                           {}

func f32(lit string) float32 {
	f, err := strconv.ParseFloat(lit, 64)
	if err != nil {
		panic(err)
	}
	return float32(f)
}

var (
	poolModel = []val{
		okv(`"sim-7b-v1"`, func(r *chatRequest) { r.Model, r.ModelServed = "sim-7b-v1", true }),
		okv(`"sim-7b-v2"`, func(r *chatRequest) { r.Model = "sim-7b-v2" }),
		okv(`""`, nop),
		badv(`null`), badv(`5`), badv(`true`), badv(`["sim-7b-v1"]`), badv(`{}`),
	}
	poolMessages = []val{
		okv(`[{"role":"user","content":"Hi"}]`, func(r *chatRequest) { r.Messages = []shared.Message{{Role: "user", Content: "Hi"}} }),
		okv(`[{"role":"system","content":""},{"role":"user","content":"x"},{"role":"assistant","content":"y","name":5}]`, func(r *chatRequest) {
			r.Messages = []shared.Message{{Role: "system"}, {Role: "user", Content: "x"}, {Role: "assistant", Content: "y"}}
		}),
		okv(`[ { "role" : "assistant" , "content" : "caf\u00e9 \ud83d\ude00 \ud800" , "extra" : [1, {"a": null}] } ]`, func(r *chatRequest) {
			r.Messages = []shared.Message{{Role: "assistant", Content: "café 😀 \ufffd"}}
		}),
		badv(`[]`), badv(`{}`), badv(`null`), badv(`"Hi"`), badv(`[1]`), badv(`[null]`), badv(`[{"role":"user"}]`), badv(`[{"content":"x"}]`),
		badv(`[{"role":"tool","content":"x"}]`), badv(`[{"role":"user","content":null}]`), badv(`[{"role":"user","content":["x"]}]`),
		badv(`[{"role":5,"content":"x"}]`), badv(`[{"role":"user","content":"x"},{"role":"developer","content":"y"}]`),
	}
	poolMaxTokens = []val{
		okv(`1`, func(r *chatRequest) { r.MaxTokens = 1 }),
		okv(`4096`, func(r *chatRequest) { r.MaxTokens = 4096 }),
		okv(`100`, func(r *chatRequest) { r.MaxTokens = 100 }),
		okv(`null`, nop),
		badv(`0`), badv(`-1`), badv(`4097`), badv(`"5"`), badv(`5.0`), badv(`1e2`), badv(`1.5`), badv(`true`), badv(`[]`), badv(`99999999999999999999`),
	}
	poolTemperature = []val{
		okv(`0`, nop), okv(`0.0`, nop), okv(`-0`, nop), okv(`-0.0`, nop), okv(`null`, nop),
		okv(`2`, func(r *chatRequest) { r.Temperature, r.TempPositive = 2, true }),
		okv(`2.0`, func(r *chatRequest) { r.Temperature, r.TempPositive = 2, true }),
		okv(`1.5`, func(r *chatRequest) { r.Temperature, r.TempPositive = 1.5, true }),
		okv(`0.015`, func(r *chatRequest) { r.Temperature, r.TempPositive = f32("0.015"), true }),
		okv(`1e-3`, func(r *chatRequest) { r.Temperature, r.TempPositive = f32("1e-3"), true }),
		okv(`1E0`, func(r *chatRequest) { r.Temperature, r.TempPositive = 1, true }),
		okv(`0.7000000000000001`, func(r *chatRequest) { r.Temperature, r.TempPositive = f32("0.7000000000000001"), true }),
		okv(`1e-400`, nop),
		badv(`2.0000000000000004`), badv(`2.1`), badv(`-0.1`), badv(`"1"`), badv(`true`), badv(`[]`), badv(`1e999`), badv(`-1e-1`),
	}
	poolTopP = []val{
		okv(`1`, nop), okv(`1.0`, nop), okv(`null`, nop),
		okv(`0`, func(r *chatRequest) { r.TopP = 0 }),
		okv(`-0`, func(r *chatRequest) { r.TopP = 0 }),
		okv(`0.9`, func(r *chatRequest) { r.TopP = f32("0.9") }),
		okv(`0.95`, func(r *chatRequest) { r.TopP = f32("0.95") }),
		okv(`5e-1`, func(r *chatRequest) { r.TopP = 0.5 }),
		badv(`1.0000000000000002`), badv(`1.5`), badv(`-0.5`), badv(`"0.9"`), badv(`false`), badv(`{}`),
	}
	poolSeed = []val{
		okv(`0`, func(r *chatRequest) { r.Seed, r.HasSeed = 0, true }),
		okv(`-0`, func(r *chatRequest) { r.Seed, r.HasSeed = 0, true }),
		okv(`-1`, func(r *chatRequest) { r.Seed, r.HasSeed = 1<<64-1, true }),
		okv(`9223372036854775807`, func(r *chatRequest) { r.Seed, r.HasSeed = 1<<63-1, true }),
		okv(`-9223372036854775808`, func(r *chatRequest) { r.Seed, r.HasSeed = 1<<63, true }),
		okv(`9007199254740993`, func(r *chatRequest) { r.Seed, r.HasSeed = 9007199254740993, true }),
		okv(`null`, nop),
		badv(`9223372036854775808`), badv(`-9223372036854775809`), badv(`1.0`), badv(`1e3`), badv(`"1"`), badv(`true`), badv(`[]`), badv(`18446744073709551615`),
	}
	poolStop = []val{
		okv(`"a"`, func(r *chatRequest) { r.Stops = []string{"a"} }),
		okv(`["a","b"]`, func(r *chatRequest) { r.Stops = []string{"a", "b"} }),
		okv(`["b","a","b","a"]`, func(r *chatRequest) { r.Stops = []string{"b", "a"} }),
		okv(`["淚愕"]`, func(r *chatRequest) { r.Stops = []string{"淚愕"} }),
		okv(`"\ud83d\ude00"`, func(r *chatRequest) { r.Stops = []string{"😀"} }),
		okv(`"\u00e9\\ud800"`, func(r *chatRequest) { r.Stops = []string{`é\ud800`} }),
		okv(`"`+strings.Repeat("a", 32)+`"`, func(r *chatRequest) { r.Stops = []string{strings.Repeat("a", 32)} }),
		okv(`[]`, nop), okv(`null`, nop),
		badv(`""`), badv(`[""]`), badv(`5`), badv(`[5]`), badv(`["a",null]`), badv(`{}`), badv(`true`),
		badv(`["a","b","c","d","e"]`), badv(`["a","a","a","a","a"]`),
		badv(`"` + strings.Repeat("a", 33) + `"`), badv(`"` + strings.Repeat("淚", 11) + `"`),
		badv(`"\ud800"`), badv(`["a","\udc00"]`), badv(`"x\ud83d"`), badv(`"\ude00\ud83d"`),
	}
	poolStream = []val{
		okv(`true`, func(r *chatRequest) { r.Stream = true }),
		okv(`false`, nop), okv(`null`, nop),
		badv(`"true"`), badv(`1`), badv(`0`), badv(`[]`),
	}
	poolStreamOptions = []val{ // valid only together with "stream": true, except null
		okv(`{}`, nop),
		okv(`{"include_usage":true}`, func(r *chatRequest) { r.IncludeUsage = true }),
		okv(`{"include_usage":false}`, nop),
		okv(`{"include_usage":null,"x":[1]}`, nop),
		okv(`{ "x" : 1 , "include_usage" : true }`, func(r *chatRequest) { r.IncludeUsage = true }),
		badv(`"x"`), badv(`[]`), badv(`5`), badv(`true`), badv(`{"include_usage":"yes"}`), badv(`{"include_usage":1}`),
	}
	// the OpenAI members that are not supported: the neutral values (accepted, no effect) and values that are not (400)
	unsupportedPools = map[string][2][]string{
		"n":                     {{`1`, `1.0`, `1e0`, `null`}, {`2`, `0`, `"1"`, `true`, `1.5`, `[1]`}},
		"logprobs":              {{`false`, `null`}, {`true`, `0`, `"false"`}},
		"top_logprobs":          {{`null`}, {`0`, `1`, `false`}},
		"tools":                 {{`[]`, `[ ]`, `null`}, {`[{}]`, `{}`, `""`}},
		"tool_choice":           {{`"none"`, `null`}, {`"auto"`, `{}`, `""`, `"required"`}},
		"functions":             {{`[]`, `null`}, {`[1]`, `{}`}},
		"function_call":         {{`"none"`, `null`}, {`"auto"`, `{}`}},
		"response_format":       {{`{"type":"text"}`, `{ "type" : "text" }`, `null`}, {`{}`, `{"type":"json_object"}`, `{"type":"text","x":1}`, `"text"`}},
		"presence_penalty":      {{`0`, `0.0`, `-0.0`, `null`}, {`0.1`, `"0"`, `true`}},
		"frequency_penalty":     {{`0`, `0.0`, `0e5`, `null`}, {`-1`, `1e-300`, `"0"`}},
		"logit_bias":            {{`{}`, `{ }`, `null`}, {`{"1":1}`, `[]`, `0`}},
		"max_completion_tokens": {{`null`}, {`1`, `0`, `"1"`}},
	}
	unsupportedNames = []string{"n", "logprobs", "top_logprobs", "tools", "tool_choice", "functions", "function_call", "response_format", "presence_penalty", "frequency_penalty", "logit_bias", "max_completion_tokens"}
	unknownMembers   = []string{`"user":"u-1"`, `"metadata":{"a":[1,2,null],"b":{}}`, `"store":false`, `"service_tier":"auto"`, `"parallel_tool_calls":true`, `"foo":null`, `"MODEL":5`, `"Max_Tokens":0`, `"bar":[[],{}]`}
)

func ws(rng *rand.Rand) string {
	return []string{"", "", "", " ", "\n", "\t", " \r\n "}[rng.IntN(7)]
}

type genCase struct {
	body  string
	valid bool
	want  chatRequest
	why   []string
}

func genBody(rng *rand.Rand) genCase {
	c := genCase{valid: true}
	c.want.MaxTokens, c.want.TopP = 256, 1
	var members []string
	add := func(name, lit string) {
		members = append(members, `"`+name+`"`+ws(rng)+":"+ws(rng)+lit)
	}
	invalid := func(why string) {
		c.valid = false
		c.why = append(c.why, why)
	}
	// choose draws a value of the pool, or leaves the member out; an absent member is valid unless it is required. About one draw
	// in twelve is an invalid value, so that a body with several members is valid often enough.
	choose := func(name string, pool []val, required bool) (v val, present bool) {
		if rng.IntN(5) == 0 {
			if required {
				invalid(name + " absent")
			}
			return val{}, false
		}
		wantBad := rng.IntN(12) == 0
		for {
			v = pool[rng.IntN(len(pool))]
			if v.ok != wantBad {
				break
			}
		}
		add(name, v.lit)
		if !v.ok {
			invalid(name + " " + v.lit)
		} else if v.set != nil {
			v.set(&c.want)
		}
		return v, true
	}
	choose("model", poolModel, true)
	choose("messages", poolMessages, true)
	choose("max_tokens", poolMaxTokens, false)
	choose("temperature", poolTemperature, false)
	choose("top_p", poolTopP, false)
	choose("seed", poolSeed, false)
	choose("stop", poolStop, false)
	// stream_options with an object is valid only together with "stream": true (null is always valid)
	options := rng.IntN(3) == 0
	var streamTrue bool
	if options && rng.IntN(10) != 0 {
		add("stream", "true")
		c.want.Stream, streamTrue = true, true
	} else {
		sv, present := choose("stream", poolStream, false)
		streamTrue = present && sv.ok && sv.lit == "true"
	}
	if options {
		v := poolStreamOptions[rng.IntN(len(poolStreamOptions))]
		add("stream_options", v.lit)
		switch {
		case !v.ok:
			invalid("stream_options " + v.lit)
		case !streamTrue:
			invalid("stream_options " + v.lit + " without stream true")
		default:
			if v.set != nil {
				v.set(&c.want)
			}
		}
	} else if rng.IntN(4) == 0 {
		add("stream_options", "null")
	}
	for _, name := range unsupportedNames {
		pools := unsupportedPools[name]
		if rng.IntN(4) != 0 {
			continue
		}
		if rng.IntN(14) == 0 {
			lit := pools[1][rng.IntN(len(pools[1]))]
			add(name, lit)
			invalid(name + " " + lit)
		} else {
			add(name, pools[0][rng.IntN(len(pools[0]))])
		}
	}
	for _, m := range unknownMembers {
		if rng.IntN(6) == 0 {
			members = append(members, strings.Replace(m, ":", ws(rng)+":"+ws(rng), 1))
		}
	}
	rng.Shuffle(len(members), func(i, j int) { members[i], members[j] = members[j], members[i] })
	c.body = ws(rng) + "{" + ws(rng) + strings.Join(members, ws(rng)+","+ws(rng)) + ws(rng) + "}" + ws(rng)
	return c
}

func TestParseChatAgainstConstruction(t *testing.T) {
	p := testParams(t)
	rng := rand.New(rand.NewPCG(20261023, 3))
	valid, invalid := 0, 0
	for i := 0; i < 15000; i++ {
		c := genBody(rng)
		got, e := parseChat(p, []byte(c.body))
		if (e == nil) != c.valid {
			t.Fatalf("case %d: parseChat error = %v, but the body is built %s (%v):\n%s", i, e, map[bool]string{true: "valid", false: "invalid"}[c.valid], c.why, c.body)
		}
		if !c.valid {
			invalid++
			if e.status != 400 {
				t.Fatalf("case %d: status %d", i, e.status)
			}
			continue
		}
		valid++
		if !reflect.DeepEqual(*got, c.want) {
			t.Fatalf("case %d: read\n%+v\nwant\n%+v\nfrom:\n%s", i, *got, c.want, c.body)
		}
	}
	t.Logf("%d valid and %d invalid bodies", valid, invalid)
	if valid < 1500 || invalid < 1500 {
		t.Errorf("the generator is lopsided: %d valid, %d invalid", valid, invalid)
	}
}

// The same bodies through the HTTP handler: the status is 200 for the valid ones (when the model is the served one: 404 for another,
// which parseChat does not decide), 400 for the others, and the job that reaches the engine is what the construction says.
func TestHandlerAgainstConstruction(t *testing.T) {
	h := newHarness(t)
	rng := rand.New(rand.NewPCG(7, 11))
	h.eng.set(func(e *fakeEngine) { e.script = say("stop", "ok") })
	n200, n404, n400 := 0, 0, 0
	for i := 0; i < 600; i++ {
		c := genBody(rng)
		r := h.post(c.body)
		want := 400
		if c.valid {
			want = 200
			if !c.want.ModelServed {
				want = 404
			}
		}
		if r.status != want {
			t.Fatalf("case %d: status %d, want %d (%v)\n%s\n%.200s", i, r.status, want, c.why, c.body, r.body)
		}
		switch want {
		case 200:
			n200++
			job := h.eng.job(h.eng.submitted() - 1).Job
			if job.MaxTokens != c.want.MaxTokens || job.Sampling.TopP != c.want.TopP || job.Sampling.Temperature != c.want.Temperature || !equalStops(job.Stops, c.want.Stops) {
				t.Fatalf("case %d: job %+v, built for %+v\n%s", i, job, c.want, c.body)
			}
			if c.want.HasSeed && job.Sampling.Seed != c.want.Seed {
				t.Fatalf("case %d: seed %d, want %d", i, job.Sampling.Seed, c.want.Seed)
			}
		case 404:
			n404++
		default:
			n400++
		}
	}
	t.Logf("%d answered 200, %d 404, %d 400", n200, n404, n400)
	if n200 < 10 || n400 < 100 {
		t.Errorf("the generator is lopsided: %d, %d, %d", n200, n404, n400)
	}
	if got := h.eng.submitted(); got != n200 {
		t.Errorf("%d jobs for %d valid requests", got, n200)
	}
}

func equalStops(a, b []string) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return reflect.DeepEqual(a, b)
}
