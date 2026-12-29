// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ops

import (
	"bytes"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"f2ref/internal/params"
	"f2ref/internal/shared"
)

// bounds are the upper bounds in seconds of the buckets of both histograms: a time per output token is some tens of milliseconds,
// a time to first token ranges from milliseconds to the 15 s of the latency objective and beyond.
var bounds = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 20, 30, 60, 120}

// Metrics holds the six series of interfaces/observability.md Section 1 and renders them in the Prometheus text format 0.0.4. The
// metric prefix and the label names come from the task parameters. It implements shared.EngineObserver and shared.RequestObserver;
// every method is safe for concurrent use.
type Metrics struct {
	prefix     string // observability.metric_prefix
	labelModel string // observability.labels.model: the name of the label "model"
	labelCode  string // observability.labels.code: the name of the label "code"
	modelID    string // model.id: the label value of llm_tokens_generated_total

	mu       sync.Mutex
	requests map[reqKey]uint64

	ttft, tpot  *histogram
	tokens      atomic.Uint64
	queue       atomic.Int64
	kvBlocks    atomic.Int64
	preemptions atomic.Uint64
	cacheHits   atomic.Uint64
	clustered   bool
	continuous  bool
}

var (
	_ shared.EngineObserver  = (*Metrics)(nil)
	_ shared.RequestObserver = (*Metrics)(nil)
)

// reqKey is one series of llm_requests_total: the label values as they are written.
type reqKey struct{ model, code string }

// NewMetrics returns the metrics of a server that serves p.Model.ID. Nothing is observed yet: every family is rendered, the counter
// of tokens at 0 for the served model, llm_requests_total without samples (it has labels, so its # TYPE line stands for it).
func NewMetrics(p *params.Params) *Metrics {
	return &Metrics{
		prefix:     p.Observability.MetricPrefix,
		labelModel: p.Observability.Labels["model"],
		labelCode:  p.Observability.Labels["code"],
		modelID:    p.Model.ID,
		continuous: p.Task != "F2-D2",
		clustered:  p.Task != "F2-D2" && p.Task != "F2-D3",
		requests:   make(map[reqKey]uint64),
		ttft:       newHistogram(),
		tpot:       newHistogram(),
	}
}

// Response counts one chat completion response, when its status line is written. model is the label value as the API mapped it.
func (m *Metrics) Response(model string, code int) {
	k := reqKey{model: model, code: strconv.Itoa(code)}
	m.mu.Lock()
	m.requests[k]++
	m.mu.Unlock()
}

// TTFT observes the time to first token of a request that succeeded, in seconds.
func (m *Metrics) TTFT(d time.Duration) { m.ttft.observe(d.Seconds()) }

// TPOT observes the time per output token of a request that succeeded with at least two completion tokens, in seconds.
func (m *Metrics) TPOT(d time.Duration) { m.tpot.observe(d.Seconds()) }

// TokensGenerated counts tokens that Step replies returned for client requests.
func (m *Metrics) TokensGenerated(n int) {
	if n > 0 {
		m.tokens.Add(uint64(n))
	}
}

// Preempted counts a resumed request after its first KV recomputation Step succeeds.
func (m *Metrics) PrefixHit(tokens int) { m.cacheHits.Add(uint64(tokens)) }

func (m *Metrics) Preempted() { m.preemptions.Add(1) }

// SetQueueDepth sets llm_queue_depth.
func (m *Metrics) SetQueueDepth(n int) { m.queue.Store(int64(n)) }

// SetKVBlocksUsed sets llm_kv_blocks_used.
func (m *Metrics) SetKVBlocksUsed(n int) { m.kvBlocks.Store(int64(n)) }

// Write renders all families in a fixed order: requests, the two histograms, tokens, queue depth, KV blocks.
func (m *Metrics) Write(w io.Writer) {
	var b bytes.Buffer
	p := m.prefix

	m.mu.Lock()
	keys := make([]reqKey, 0, len(m.requests))
	vals := make(map[reqKey]uint64, len(m.requests))
	for k, v := range m.requests {
		keys = append(keys, k)
		vals[k] = v
	}
	m.mu.Unlock()
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].model != keys[j].model {
			return keys[i].model < keys[j].model
		}
		return keys[i].code < keys[j].code
	})
	family(&b, p+"requests_total", "counter", "Chat completion responses sent, by model and HTTP status code.")
	for _, k := range keys {
		b.WriteString(p + "requests_total{" + m.labelModel + "=\"" + escape(k.model) + "\"," + m.labelCode + "=\"" + escape(k.code) + "\"} ")
		b.WriteString(strconv.FormatUint(vals[k], 10))
		b.WriteByte('\n')
	}

	family(&b, p+"ttft_seconds", "histogram", "Seconds from the request fully received to the first token event written.")
	m.ttft.write(&b, p+"ttft_seconds")
	family(&b, p+"tpot_seconds", "histogram", "Seconds per output token, from the first to the last token, of requests with at least 2 completion tokens.")
	m.tpot.write(&b, p+"tpot_seconds")

	family(&b, p+"tokens_generated_total", "counter", "Tokens that the device returned to the server for client requests.")
	b.WriteString(p + "tokens_generated_total{" + m.labelModel + "=\"" + escape(m.modelID) + "\"} ")
	b.WriteString(strconv.FormatUint(m.tokens.Load(), 10))
	b.WriteByte('\n')

	family(&b, p+"queue_depth", "gauge", "Chat completion requests in flight that no Step has included yet.")
	b.WriteString(p + "queue_depth " + strconv.FormatInt(m.queue.Load(), 10) + "\n")
	family(&b, p+"kv_blocks_used", "gauge", "KV blocks that the server holds allocated on the device, reserve included.")
	b.WriteString(p + "kv_blocks_used " + strconv.FormatInt(m.kvBlocks.Load(), 10) + "\n")

	if m.continuous {
		family(&b, p+"preemptions_total", "counter", "Preemptions whose KV recomputation has begun on the device.")
		b.WriteString(p + "preemptions_total " + strconv.FormatUint(m.preemptions.Load(), 10) + "\n")
	}
	if m.clustered {
		family(&b, p+"prefix_cache_hit_tokens_total", "counter", "Prompt tokens reused from the replica prefix cache.")
		b.WriteString(p + "prefix_cache_hit_tokens_total " + strconv.FormatUint(m.cacheHits.Load(), 10) + "\n")
	}
	w.Write(b.Bytes())
}

// family writes the # HELP and # TYPE lines of one metric family.
func family(b *bytes.Buffer, name, typ, help string) {
	b.WriteString("# HELP " + name + " " + help + "\n")
	b.WriteString("# TYPE " + name + " " + typ + "\n")
}

// escape escapes a label value: backslash, double quote and line feed (the text format 0.0.4).
func escape(s string) string {
	if !strings.ContainsAny(s, "\\\"\n") {
		return s
	}
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(s)
}

// histogram is a cumulative-bucket histogram of seconds; one lock makes every rendering consistent (_count equals the +Inf bucket).
type histogram struct {
	mu     sync.Mutex
	counts []uint64 // per bucket, not cumulative; the last element is the +Inf bucket
	sum    float64
	count  uint64
}

func newHistogram() *histogram { return &histogram{counts: make([]uint64, len(bounds)+1)} }

// observe adds one observation of v seconds; an observation lands in the first bucket whose bound it does not exceed ("le").
func (h *histogram) observe(v float64) {
	if !(v >= 0) { // negative or NaN: a clock that stepped back must not poison _sum
		v = 0
	}
	i := sort.SearchFloat64s(bounds, v)
	h.mu.Lock()
	h.counts[i]++
	h.sum += v
	h.count++
	h.mu.Unlock()
}

func (h *histogram) write(b *bytes.Buffer, name string) {
	h.mu.Lock()
	counts := append([]uint64(nil), h.counts...)
	sum, count := h.sum, h.count
	h.mu.Unlock()
	var cum uint64
	for i, ub := range bounds {
		cum += counts[i]
		b.WriteString(name + "_bucket{le=\"" + strconv.FormatFloat(ub, 'g', -1, 64) + "\"} " + strconv.FormatUint(cum, 10) + "\n")
	}
	cum += counts[len(bounds)]
	b.WriteString(name + "_bucket{le=\"+Inf\"} " + strconv.FormatUint(cum, 10) + "\n")
	b.WriteString(name + "_sum " + strconv.FormatFloat(sum, 'g', -1, 64) + "\n")
	b.WriteString(name + "_count " + strconv.FormatUint(count, 10) + "\n")
}
