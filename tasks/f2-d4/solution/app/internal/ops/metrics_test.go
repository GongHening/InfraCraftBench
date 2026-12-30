// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ops

import (
	"bufio"
	"bytes"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"f2ref"
	"f2ref/internal/params"
	"f2ref/internal/shared"
)

func testParams(t testing.TB) *params.Params {
	t.Helper()
	p, err := params.Load(f2ref.ParamsJSON)
	if err != nil {
		t.Fatalf("params.Load(params.json): %v", err)
	}
	return p
}

func render(m *Metrics, replicas shared.Figures) string {
	var b bytes.Buffer
	m.Write(&b, replicas)
	return b.String()
}

// diff reports the first line at which two renderings differ.
func diff(got, want string) string {
	g, w := strings.Split(got, "\n"), strings.Split(want, "\n")
	for i := 0; i < len(g) || i < len(w); i++ {
		var gl, wl string
		if i < len(g) {
			gl = g[i]
		}
		if i < len(w) {
			wl = w[i]
		}
		if gl != wl {
			return fmt.Sprintf("line %d:\n got: %q\nwant: %q", i+1, gl, wl)
		}
	}
	return ""
}

// goldenFresh is the exposition of a server that has seen nothing yet: every family is there, the counter with labels and no
// observation by its # TYPE line only, the token counter at 0 for the served model.
const goldenFresh = `# HELP llm_requests_total Chat completion responses sent, by model and HTTP status code.
# TYPE llm_requests_total counter
# HELP llm_ttft_seconds Seconds from the request fully received to the first token event written.
# TYPE llm_ttft_seconds histogram
llm_ttft_seconds_bucket{le="0.005"} 0
llm_ttft_seconds_bucket{le="0.01"} 0
llm_ttft_seconds_bucket{le="0.025"} 0
llm_ttft_seconds_bucket{le="0.05"} 0
llm_ttft_seconds_bucket{le="0.1"} 0
llm_ttft_seconds_bucket{le="0.25"} 0
llm_ttft_seconds_bucket{le="0.5"} 0
llm_ttft_seconds_bucket{le="1"} 0
llm_ttft_seconds_bucket{le="2.5"} 0
llm_ttft_seconds_bucket{le="5"} 0
llm_ttft_seconds_bucket{le="10"} 0
llm_ttft_seconds_bucket{le="15"} 0
llm_ttft_seconds_bucket{le="20"} 0
llm_ttft_seconds_bucket{le="30"} 0
llm_ttft_seconds_bucket{le="60"} 0
llm_ttft_seconds_bucket{le="120"} 0
llm_ttft_seconds_bucket{le="+Inf"} 0
llm_ttft_seconds_sum 0
llm_ttft_seconds_count 0
# HELP llm_tpot_seconds Seconds per output token, from the first to the last token, of requests with at least 2 completion tokens.
# TYPE llm_tpot_seconds histogram
llm_tpot_seconds_bucket{le="0.005"} 0
llm_tpot_seconds_bucket{le="0.01"} 0
llm_tpot_seconds_bucket{le="0.025"} 0
llm_tpot_seconds_bucket{le="0.05"} 0
llm_tpot_seconds_bucket{le="0.1"} 0
llm_tpot_seconds_bucket{le="0.25"} 0
llm_tpot_seconds_bucket{le="0.5"} 0
llm_tpot_seconds_bucket{le="1"} 0
llm_tpot_seconds_bucket{le="2.5"} 0
llm_tpot_seconds_bucket{le="5"} 0
llm_tpot_seconds_bucket{le="10"} 0
llm_tpot_seconds_bucket{le="15"} 0
llm_tpot_seconds_bucket{le="20"} 0
llm_tpot_seconds_bucket{le="30"} 0
llm_tpot_seconds_bucket{le="60"} 0
llm_tpot_seconds_bucket{le="120"} 0
llm_tpot_seconds_bucket{le="+Inf"} 0
llm_tpot_seconds_sum 0
llm_tpot_seconds_count 0
# HELP llm_tokens_generated_total Tokens that the devices returned to the server for client requests.
# TYPE llm_tokens_generated_total counter
llm_tokens_generated_total{model="sim-7b-v1"} 0
# HELP llm_queue_depth Chat completion requests in flight that no Step has included yet.
# TYPE llm_queue_depth gauge
llm_queue_depth 0
# HELP llm_kv_blocks_used KV blocks that the server holds allocated on the devices, reserves included.
# TYPE llm_kv_blocks_used gauge
llm_kv_blocks_used 0
# HELP llm_preemptions_total Preemptions whose KV recomputation has begun on the device.
# TYPE llm_preemptions_total counter
llm_preemptions_total 0
# HELP llm_prefix_cache_hit_tokens_total Prompt tokens whose KV came from a prefix cache instead of a prefill.
# TYPE llm_prefix_cache_hit_tokens_total counter
llm_prefix_cache_hit_tokens_total 0
`

// goldenUsed is the exposition after a few observations (values exact in binary, so the sums print without rounding noise).
const goldenUsed = `# HELP llm_requests_total Chat completion responses sent, by model and HTTP status code.
# TYPE llm_requests_total counter
llm_requests_total{model="sim-7b-v1",code="200"} 2
llm_requests_total{model="sim-7b-v1",code="500"} 1
llm_requests_total{model="unknown",code="400"} 1
llm_requests_total{model="unknown",code="503"} 3
# HELP llm_ttft_seconds Seconds from the request fully received to the first token event written.
# TYPE llm_ttft_seconds histogram
llm_ttft_seconds_bucket{le="0.005"} 0
llm_ttft_seconds_bucket{le="0.01"} 0
llm_ttft_seconds_bucket{le="0.025"} 0
llm_ttft_seconds_bucket{le="0.05"} 0
llm_ttft_seconds_bucket{le="0.1"} 0
llm_ttft_seconds_bucket{le="0.25"} 1
llm_ttft_seconds_bucket{le="0.5"} 1
llm_ttft_seconds_bucket{le="1"} 1
llm_ttft_seconds_bucket{le="2.5"} 2
llm_ttft_seconds_bucket{le="5"} 2
llm_ttft_seconds_bucket{le="10"} 2
llm_ttft_seconds_bucket{le="15"} 2
llm_ttft_seconds_bucket{le="20"} 3
llm_ttft_seconds_bucket{le="30"} 3
llm_ttft_seconds_bucket{le="60"} 3
llm_ttft_seconds_bucket{le="120"} 3
llm_ttft_seconds_bucket{le="+Inf"} 4
llm_ttft_seconds_sum 222.25
llm_ttft_seconds_count 4
# HELP llm_tpot_seconds Seconds per output token, from the first to the last token, of requests with at least 2 completion tokens.
# TYPE llm_tpot_seconds histogram
llm_tpot_seconds_bucket{le="0.005"} 0
llm_tpot_seconds_bucket{le="0.01"} 0
llm_tpot_seconds_bucket{le="0.025"} 1
llm_tpot_seconds_bucket{le="0.05"} 1
llm_tpot_seconds_bucket{le="0.1"} 2
llm_tpot_seconds_bucket{le="0.25"} 2
llm_tpot_seconds_bucket{le="0.5"} 2
llm_tpot_seconds_bucket{le="1"} 2
llm_tpot_seconds_bucket{le="2.5"} 2
llm_tpot_seconds_bucket{le="5"} 2
llm_tpot_seconds_bucket{le="10"} 2
llm_tpot_seconds_bucket{le="15"} 2
llm_tpot_seconds_bucket{le="20"} 2
llm_tpot_seconds_bucket{le="30"} 2
llm_tpot_seconds_bucket{le="60"} 2
llm_tpot_seconds_bucket{le="120"} 2
llm_tpot_seconds_bucket{le="+Inf"} 2
llm_tpot_seconds_sum 0.078125
llm_tpot_seconds_count 2
# HELP llm_tokens_generated_total Tokens that the devices returned to the server for client requests.
# TYPE llm_tokens_generated_total counter
llm_tokens_generated_total{model="sim-7b-v1"} 12
# HELP llm_queue_depth Chat completion requests in flight that no Step has included yet.
# TYPE llm_queue_depth gauge
llm_queue_depth 3
# HELP llm_kv_blocks_used KV blocks that the server holds allocated on the devices, reserves included.
# TYPE llm_kv_blocks_used gauge
llm_kv_blocks_used 336
# HELP llm_preemptions_total Preemptions whose KV recomputation has begun on the device.
# TYPE llm_preemptions_total counter
llm_preemptions_total 1
# HELP llm_prefix_cache_hit_tokens_total Prompt tokens whose KV came from a prefix cache instead of a prefill.
# TYPE llm_prefix_cache_hit_tokens_total counter
llm_prefix_cache_hit_tokens_total 1024
`

// goldenVariant is a variant that renames the prefix and both labels: only the values of the parameters change.
const goldenVariant = `# HELP x_requests_total Chat completion responses sent, by model and HTTP status code.
# TYPE x_requests_total counter
x_requests_total{m="sim-7b-v1",c="200"} 1
# HELP x_ttft_seconds Seconds from the request fully received to the first token event written.
# TYPE x_ttft_seconds histogram
x_ttft_seconds_bucket{le="0.005"} 0
x_ttft_seconds_bucket{le="0.01"} 0
x_ttft_seconds_bucket{le="0.025"} 0
x_ttft_seconds_bucket{le="0.05"} 0
x_ttft_seconds_bucket{le="0.1"} 0
x_ttft_seconds_bucket{le="0.25"} 0
x_ttft_seconds_bucket{le="0.5"} 0
x_ttft_seconds_bucket{le="1"} 0
x_ttft_seconds_bucket{le="2.5"} 0
x_ttft_seconds_bucket{le="5"} 0
x_ttft_seconds_bucket{le="10"} 0
x_ttft_seconds_bucket{le="15"} 0
x_ttft_seconds_bucket{le="20"} 0
x_ttft_seconds_bucket{le="30"} 0
x_ttft_seconds_bucket{le="60"} 0
x_ttft_seconds_bucket{le="120"} 0
x_ttft_seconds_bucket{le="+Inf"} 0
x_ttft_seconds_sum 0
x_ttft_seconds_count 0
# HELP x_tpot_seconds Seconds per output token, from the first to the last token, of requests with at least 2 completion tokens.
# TYPE x_tpot_seconds histogram
x_tpot_seconds_bucket{le="0.005"} 0
x_tpot_seconds_bucket{le="0.01"} 0
x_tpot_seconds_bucket{le="0.025"} 0
x_tpot_seconds_bucket{le="0.05"} 0
x_tpot_seconds_bucket{le="0.1"} 0
x_tpot_seconds_bucket{le="0.25"} 0
x_tpot_seconds_bucket{le="0.5"} 0
x_tpot_seconds_bucket{le="1"} 0
x_tpot_seconds_bucket{le="2.5"} 0
x_tpot_seconds_bucket{le="5"} 0
x_tpot_seconds_bucket{le="10"} 0
x_tpot_seconds_bucket{le="15"} 0
x_tpot_seconds_bucket{le="20"} 0
x_tpot_seconds_bucket{le="30"} 0
x_tpot_seconds_bucket{le="60"} 0
x_tpot_seconds_bucket{le="120"} 0
x_tpot_seconds_bucket{le="+Inf"} 0
x_tpot_seconds_sum 0
x_tpot_seconds_count 0
# HELP x_tokens_generated_total Tokens that the devices returned to the server for client requests.
# TYPE x_tokens_generated_total counter
x_tokens_generated_total{m="sim-7b-v1"} 0
# HELP x_queue_depth Chat completion requests in flight that no Step has included yet.
# TYPE x_queue_depth gauge
x_queue_depth 0
# HELP x_kv_blocks_used KV blocks that the server holds allocated on the devices, reserves included.
# TYPE x_kv_blocks_used gauge
x_kv_blocks_used 0
# HELP x_preemptions_total Preemptions whose KV recomputation has begun on the device.
# TYPE x_preemptions_total counter
x_preemptions_total 0
# HELP x_prefix_cache_hit_tokens_total Prompt tokens whose KV came from a prefix cache instead of a prefill.
# TYPE x_prefix_cache_hit_tokens_total counter
x_prefix_cache_hit_tokens_total 0
`

func TestGoldenFresh(t *testing.T) {
	m := NewMetrics(testParams(t))
	if d := diff(render(m, shared.Figures{}), goldenFresh); d != "" {
		t.Fatalf("fresh exposition differs from the golden text: %s", d)
	}
}

func TestGoldenUsed(t *testing.T) {
	m := NewMetrics(testParams(t))
	m.Response("unknown", 503)
	m.Response("sim-7b-v1", 200)
	m.Response("unknown", 503)
	m.Response("unknown", 400)
	m.Response("sim-7b-v1", 200)
	m.Response("sim-7b-v1", 500)
	m.Response("unknown", 503)
	for _, d := range []time.Duration{250 * time.Millisecond, 2 * time.Second, 20 * time.Second, 200 * time.Second} {
		m.TTFT(d) // 20 s sits exactly on a bound: "le" is inclusive
	}
	m.TPOT(15625 * time.Microsecond)
	m.TPOT(62500 * time.Microsecond)
	replicas := shared.Figures{TokensGenerated: 12, Preemptions: 1, PrefixHitTokens: 1024, QueueDepth: 3, KVBlocksUsed: 336, CacheBlocks: 64}
	if d := diff(render(m, replicas), goldenUsed); d != "" {
		t.Fatalf("exposition differs from the golden text: %s", d)
	}
}

// The figures of an engine are what it has told its observer, and those of the replicas add up.
func TestEngineMetrics(t *testing.T) {
	var a, b EngineMetrics
	a.TokensGenerated(5)
	a.TokensGenerated(7)
	a.SetQueueDepth(9)
	a.SetQueueDepth(3)
	a.SetKVBlocksUsed(336)
	a.Preempted()
	a.PrefixHit(1024)
	b.TokensGenerated(1)
	b.SetKVBlocksUsed(7)
	b.SetKVBlocksUsed(0)
	sum := a.Figures()
	sum.Add(b.Figures())
	want := shared.Figures{TokensGenerated: 13, Preemptions: 1, PrefixHitTokens: 1024, QueueDepth: 3, KVBlocksUsed: 336}
	if sum != want {
		t.Fatalf("the figures add up to %+v, want %+v", sum, want)
	}
}

// The prefix and the label names are parameters of the variant, never literals of the server.
func TestNamesFromParams(t *testing.T) {
	p := testParams(t)
	q := *p
	q.Observability = p.Observability
	q.Observability.MetricPrefix = "x_"
	q.Observability.Labels = map[string]string{"model": "m", "code": "c", "tenant": "tenant", "state": "state"}
	m := NewMetrics(&q)
	m.Response("sim-7b-v1", 200)
	if d := diff(render(m, shared.Figures{}), goldenVariant); d != "" {
		t.Fatalf("exposition of a renamed variant differs from the golden text: %s", d)
	}
}

// The label values that API gives are written as they are; the three characters of the text format are escaped.
func TestLabelValueEscaping(t *testing.T) {
	m := NewMetrics(testParams(t))
	m.Response("a\"b\\c\nd", 200)
	want := "llm_requests_total{model=\"a\\\"b\\\\c\\nd\",code=\"200\"} 1\n"
	if got := render(m, shared.Figures{}); !strings.Contains(got, want) {
		t.Fatalf("escaped series %q not in:\n%s", want, got)
	}
}

// ---- a small parser of the text format 0.0.4, independent of the renderer, for the structural checks

var (
	sampleRE = regexp.MustCompile(`^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})? (\S+)$`)
	labelRE  = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"(,|$)`)
)

type sample struct {
	name   string
	labels map[string]string
	value  float64
}

type exposition struct {
	types   map[string]string
	helps   map[string]bool
	samples []sample
}

func parseExposition(t *testing.T, text string) *exposition {
	t.Helper()
	e := &exposition{types: map[string]string{}, helps: map[string]bool{}}
	if !strings.HasSuffix(text, "\n") {
		t.Fatalf("the exposition does not end with a line feed")
	}
	sc := bufio.NewScanner(strings.NewReader(text))
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			t.Fatalf("empty line in the exposition")
		case strings.HasPrefix(line, "# HELP "):
			f := strings.Fields(line)
			e.helps[f[2]] = true
		case strings.HasPrefix(line, "# TYPE "):
			f := strings.Fields(line)
			if len(f) != 4 {
				t.Fatalf("bad TYPE line %q", line)
			}
			if _, dup := e.types[f[2]]; dup {
				t.Fatalf("family %s declared twice", f[2])
			}
			e.types[f[2]] = f[3]
		case strings.HasPrefix(line, "#"):
			t.Fatalf("unknown comment line %q", line)
		default:
			mm := sampleRE.FindStringSubmatch(line)
			if mm == nil {
				t.Fatalf("cannot parse sample line %q", line)
			}
			v, err := strconv.ParseFloat(mm[4], 64)
			if err != nil {
				t.Fatalf("bad value in %q: %v", line, err)
			}
			labels := map[string]string{}
			rest := mm[3]
			for rest != "" {
				lm := labelRE.FindStringSubmatchIndex(rest)
				if lm == nil || lm[0] != 0 {
					t.Fatalf("bad labels in %q", line)
				}
				labels[rest[lm[2]:lm[3]]] = rest[lm[4]:lm[5]]
				rest = rest[lm[1]:]
			}
			e.samples = append(e.samples, sample{mm[1], labels, v})
		}
	}
	return e
}

func (e *exposition) get(name string, kv ...string) (float64, bool) {
next:
	for _, s := range e.samples {
		if s.name != name {
			continue
		}
		for i := 0; i+1 < len(kv); i += 2 {
			if s.labels[kv[i]] != kv[i+1] {
				continue next
			}
		}
		return s.value, true
	}
	return 0, false
}

// Whatever is observed, the exposition is well formed: every family has HELP and TYPE, histogram buckets are cumulative and
// end in +Inf, _count equals the +Inf bucket, and the series carry exactly the label names of the card.
func TestStructure(t *testing.T) {
	m := NewMetrics(testParams(t))
	for i := 0; i < 500; i++ {
		m.Response([]string{"sim-7b-v1", "unknown"}[i%2], []int{200, 400, 503}[i%3])
		m.TTFT(time.Duration(i*i) * time.Millisecond)
		m.TPOT(time.Duration(i) * time.Millisecond)
	}
	e := parseExposition(t, render(m, shared.Figures{TokensGenerated: 1500, Preemptions: 2, PrefixHitTokens: 4096, QueueDepth: 5, KVBlocksUsed: 1344}))
	want := map[string]string{
		"llm_requests_total": "counter", "llm_ttft_seconds": "histogram", "llm_tpot_seconds": "histogram",
		"llm_tokens_generated_total": "counter", "llm_queue_depth": "gauge", "llm_kv_blocks_used": "gauge", "llm_preemptions_total": "counter",
		"llm_prefix_cache_hit_tokens_total": "counter",
	}
	if len(e.types) != len(want) {
		t.Fatalf("families %v, want %v", e.types, want)
	}
	for name, typ := range want {
		if e.types[name] != typ {
			t.Errorf("family %s has type %q, want %q", name, e.types[name], typ)
		}
		if !e.helps[name] {
			t.Errorf("family %s has no HELP line", name)
		}
	}
	for _, s := range e.samples {
		switch {
		case s.name == "llm_requests_total":
			if len(s.labels) != 2 || s.labels["model"] == "" || s.labels["code"] == "" {
				t.Errorf("llm_requests_total sample with labels %v", s.labels)
			}
		case s.name == "llm_tokens_generated_total":
			if len(s.labels) != 1 || s.labels["model"] != "sim-7b-v1" {
				t.Errorf("llm_tokens_generated_total sample with labels %v", s.labels)
			}
		case strings.HasSuffix(s.name, "_bucket"):
			if len(s.labels) != 1 || s.labels["le"] == "" {
				t.Errorf("bucket sample with labels %v", s.labels)
			}
		default:
			if len(s.labels) != 0 {
				t.Errorf("%s has labels %v", s.name, s.labels)
			}
		}
	}
	for _, h := range []string{"llm_ttft_seconds", "llm_tpot_seconds"} {
		prev := -1.0
		var inf float64
		n := 0
		for _, s := range e.samples {
			if s.name != h+"_bucket" {
				continue
			}
			n++
			if s.value < prev {
				t.Errorf("%s: bucket le=%s (%v) is smaller than the one before (%v)", h, s.labels["le"], s.value, prev)
			}
			prev = s.value
			if s.labels["le"] == "+Inf" {
				inf = s.value
			}
		}
		if n != len(bounds)+1 {
			t.Errorf("%s has %d buckets, want %d", h, n, len(bounds)+1)
		}
		if cnt, ok := e.get(h + "_count"); !ok || cnt != inf || cnt != 500 {
			t.Errorf("%s_count = %v (found %v), +Inf bucket = %v, want 500", h, cnt, ok, inf)
		}
		if sum, ok := e.get(h + "_sum"); !ok || !(sum > 0) || math.IsInf(sum, 0) {
			t.Errorf("%s_sum = %v (found %v)", h, sum, ok)
		}
	}
	if v, _ := e.get("llm_requests_total", "model", "sim-7b-v1", "code", "200"); v == 0 {
		t.Errorf("llm_requests_total{model=sim-7b-v1,code=200} not found or 0")
	}
}

// The observations are in seconds: 1500 ms is 1.5 and lands in the bucket le="2.5", not 1500 anywhere.
func TestObservationsAreSeconds(t *testing.T) {
	m := NewMetrics(testParams(t))
	m.TTFT(1500 * time.Millisecond)
	m.TPOT(40 * time.Millisecond)
	e := parseExposition(t, render(m, shared.Figures{}))
	if v, _ := e.get("llm_ttft_seconds_sum"); v != 1.5 {
		t.Errorf("llm_ttft_seconds_sum = %v, want 1.5", v)
	}
	if v, _ := e.get("llm_ttft_seconds_bucket", "le", "1"); v != 0 {
		t.Errorf("le=1 bucket = %v, want 0", v)
	}
	if v, _ := e.get("llm_ttft_seconds_bucket", "le", "2.5"); v != 1 {
		t.Errorf("le=2.5 bucket = %v, want 1", v)
	}
	if v, _ := e.get("llm_tpot_seconds_sum"); v != 0.04 {
		t.Errorf("llm_tpot_seconds_sum = %v, want 0.04", v)
	}
}

// A negative or absurd duration must not poison _sum.
func TestOddDurations(t *testing.T) {
	m := NewMetrics(testParams(t))
	m.TTFT(-5 * time.Second)
	m.TTFT(time.Duration(math.MaxInt64))
	e := parseExposition(t, render(m, shared.Figures{}))
	if v, _ := e.get("llm_ttft_seconds_count"); v != 2 {
		t.Errorf("count = %v, want 2", v)
	}
	if v, _ := e.get("llm_ttft_seconds_bucket", "le", "0.005"); v != 1 {
		t.Errorf("the negative duration is not in the first bucket: %v", v)
	}
	// the negative duration counts as 0, the huge one as itself
	if v, _ := e.get("llm_ttft_seconds_sum"); v != time.Duration(math.MaxInt64).Seconds() {
		t.Errorf("sum = %v, want %v", v, time.Duration(math.MaxInt64).Seconds())
	}
}

// Concurrent observation and rendering under -race; the totals add up and every rendering is self-consistent.
func TestConcurrent(t *testing.T) {
	m := NewMetrics(testParams(t))
	var engine EngineMetrics
	const workers, each = 8, 2000
	var wg sync.WaitGroup
	stop := make(chan struct{})
	var readers sync.WaitGroup
	readers.Add(1)
	go func() {
		defer readers.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			e := parseExposition(t, render(m, engine.Figures()))
			inf, _ := e.get("llm_ttft_seconds_bucket", "le", "+Inf")
			cnt, _ := e.get("llm_ttft_seconds_count")
			if inf != cnt {
				t.Errorf("a rendering where the +Inf bucket (%v) and _count (%v) differ", inf, cnt)
				return
			}
		}
	}()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				m.Response("sim-7b-v1", 200)
				m.TTFT(time.Duration(i) * time.Millisecond)
				m.TPOT(time.Duration(i) * time.Microsecond)
				engine.TokensGenerated(2)
				engine.SetQueueDepth(i)
				engine.SetKVBlocksUsed(w)
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	readers.Wait()
	e := parseExposition(t, render(m, engine.Figures()))
	if v, _ := e.get("llm_requests_total", "model", "sim-7b-v1", "code", "200"); v != workers*each {
		t.Errorf("requests = %v, want %d", v, workers*each)
	}
	if v, _ := e.get("llm_tokens_generated_total", "model", "sim-7b-v1"); v != 2*workers*each {
		t.Errorf("tokens = %v, want %d", v, 2*workers*each)
	}
	if v, _ := e.get("llm_ttft_seconds_count"); v != workers*each {
		t.Errorf("ttft count = %v, want %d", v, workers*each)
	}
	if v, _ := e.get("llm_tpot_seconds_count"); v != workers*each {
		t.Errorf("tpot count = %v, want %d", v, workers*each)
	}
}
