// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	releaseV1 = "sim-7b-v1"
	releaseV2 = "sim-7b-v2"
)

var validTag = regexp.MustCompile(`^[a-zA-Z0-9._:/@=+\-]{1,64}$`)
var validKey = regexp.MustCompile(`^[a-zA-Z0-9._:\-]{1,128}$`)

// call is a validated completion request.
type call struct {
	tenant   Tenant
	key      string
	tag      string // request ID
	unit     string // name of the unit that tenant and key identify
	release  string
	class    string // interactive or batch
	payload  []byte // body in a canonical form: equal requests have equal bytes
	maximum  int    // max_tokens
	stream   bool
	usage    bool // the stream reports its usage
	deadline time.Time
	streamID string // the interrupted stream to resume, empty for a new call
	pinned   string // its release
	cursor   int    // index of the last content event that the client has, -1 without any
}

func validate(m map[string]any) bool {
	if x, ok := m["max_tokens"]; ok {
		_, text := x.(string)
		n, err := strconv.Atoi(fmt.Sprint(x))
		if text || err != nil || n < 1 || n > 2048 {
			return false
		}
	}
	if x, ok := m["seed"]; ok {
		_, ok := x.(json.Number)
		_, err := strconv.ParseInt(fmt.Sprint(x), 10, 64)
		if !ok || err != nil {
			return false
		}
	}
	for _, k := range []string{"temperature", "top_p"} {
		if x, ok := m[k]; ok {
			n, ok := x.(json.Number)
			v, err := n.Float64()
			if !ok || err != nil || k == "temperature" && (v < 0 || v > 2) || k == "top_p" && (v <= 0 || v > 1) {
				return false
			}
		}
	}
	if v, ok := m["stream"]; ok {
		if _, ok := v.(bool); !ok {
			return false
		}
	}
	msgs, ok := m["messages"].([]any)
	if !ok || len(msgs) == 0 || len(msgs) > 128 {
		return false
	}
	for _, raw := range msgs {
		msg, ok := raw.(map[string]any)
		if !ok {
			return false
		}
		role, _ := msg["role"].(string)
		content, ok := msg["content"].(string)
		if !ok || strings.ContainsRune(content, 0) || role != "user" && role != "assistant" && role != "system" {
			return false
		}
	}
	return true
}

// canonical gives equal numbers one spelling. Encoding the result again also settles the order of the
// members, the white space and the escapes, so two clients that write the same request differently
// agree on its bytes.
func canonical(value any) any {
	switch v := value.(type) {
	case json.Number:
		if n, err := v.Int64(); err == nil {
			return n
		}
		f, err := v.Float64()
		if err != nil {
			return v
		}
		if f == math.Trunc(f) && math.Abs(f) < 1<<53 {
			return int64(f)
		}
		return f
	case map[string]any:
		for name, member := range v {
			v[name] = canonical(member)
		}
	case []any:
		for i, item := range v {
			v[i] = canonical(item)
		}
	}
	return value
}

// parse reads a completion request. It answers an invalid one itself and returns nil.
func (s *Server) parse(w http.ResponseWriter, r *http.Request) *call {
	if r.Method != "POST" {
		fail(w, 405, "method")
		return nil
	}
	tenant, ok := s.authenticate(r)
	if !ok {
		w.Header().Set("WWW-Authenticate", "Bearer")
		fail(w, 401, "invalid_api_key")
		return nil
	}
	var body map[string]any
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	d.UseNumber()
	if d.Decode(&body) != nil || !validate(body) || d.Decode(new(any)) != io.EOF {
		fail(w, 400, "invalid_request")
		return nil
	}
	c := &call{
		tenant:   tenant,
		key:      r.Header.Get("Idempotency-Key"),
		tag:      r.Header.Get("X-IDD-Request-Id"),
		class:    "interactive",
		maximum:  64,
		streamID: r.Header.Get("X-IDD-Stream-Id"),
		pinned:   r.Header.Get("X-IDD-Release"),
		cursor:   -1,
	}
	c.release, _ = body["model"].(string)
	if c.release == "sim-7b" {
		c.release = releaseV1
	}
	if c.release != releaseV1 && c.release != releaseV2 {
		fail(w, 404, "model_not_found")
		return nil
	}
	if c.key == "" {
		c.key = identifier()
	}
	if c.tag == "" {
		c.tag = identifier()
	}
	if !validTag.MatchString(c.tag) || !validKey.MatchString(c.key) {
		fail(w, 400, "invalid_identity")
		return nil
	}
	now := time.Now()
	c.deadline = now.Add(10 * time.Second)
	if h := r.Header.Get("X-IDD-Deadline-Ms"); h != "" {
		n, err := strconv.ParseInt(h, 10, 64)
		if err != nil {
			fail(w, 400, "invalid_deadline")
			return nil
		}
		c.deadline = time.UnixMilli(n)
	}
	if !now.Before(c.deadline) {
		fail(w, 408, "deadline")
		return nil
	}
	if c.streamID != "" {
		n, err := strconv.Atoi(r.Header.Get("Last-Event-ID"))
		if err != nil || n < -1 {
			fail(w, 409, "invalid_cursor")
			return nil
		}
		c.cursor = n
	}
	if r.Header.Get("X-IDD-Class") == "batch" {
		c.class = "batch"
	}
	if n, ok := body["max_tokens"]; ok {
		c.maximum, _ = strconv.Atoi(fmt.Sprint(n))
	}
	c.stream, _ = body["stream"].(bool)
	if options, ok := body["stream_options"].(map[string]any); ok {
		c.usage, _ = options["include_usage"].(bool)
	}
	c.payload, _ = json.Marshal(canonical(body))
	c.unit = unitName(tenant.ID, c.key)
	return c
}

func unitName(tenant, key string) string {
	digest := sha256.Sum256([]byte(tenant + "\x00" + key))
	return hex.EncodeToString(digest[:])
}
