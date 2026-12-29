// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package textstream

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"f2ref/internal/shared"
	"f2ref/internal/simtok/streamref"
	"f2ref/internal/simtok/vectors"
)

const eos = 2 // the EOS token (tokenizer.md Section 1)

// drive is the driver of tokenizer.md Section 10 (kind stream), the one that the server's engine applies to every sampled token:
// EOS gives finish(); a token that completes a stop string gives its push; the max_tokens-th token gives push followed by finish.
// reason is "" when the tokens ran out before any of the three happened.
func drive(s shared.TextStream, tokens []uint32, maxTokens int) (events []string, reason string) {
	for i, tok := range tokens {
		if tok == eos {
			return append(events, s.Finish()), "stop"
		}
		text := s.Push(tok)
		if s.Stopped() {
			return append(events, text), "stop"
		}
		if i+1 == maxTokens {
			return append(events, text+s.Finish()), "length"
		}
		events = append(events, text)
	}
	return events, ""
}

var (
	tableOnce sync.Once
	table     [][]byte
	tableErr  error
	mergesFn  string

	libOnce sync.Once
	libRef  *streamref.Lib
	libErr  error
)

// refLib is libsimtok loaded once for the whole test binary (loading parses 32496 merges; it is never closed).
func refLib(t testing.TB) *streamref.Lib {
	t.Helper()
	tokenTable(t)
	libOnce.Do(func() { libRef, libErr = streamref.Load(mergesFn) })
	if libErr != nil {
		t.Fatalf("libsimtok: %v", libErr)
	}
	return libRef
}

// tokenTable is the byte table of the vocabulary, built from the merges file of the task package without libsimtok.
func tokenTable(t testing.TB) [][]byte {
	t.Helper()
	tableOnce.Do(func() {
		mergesFn, tableErr = vectors.Path("simtok-v0.merges")
		if tableErr == nil {
			table, tableErr = vectors.TokenBytes(mergesFn)
		}
	})
	if tableErr != nil {
		t.Fatalf("token table: %v", tableErr)
	}
	return table
}

func unhex(t testing.TB, s string) string {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("bad hex %q: %v", s, err)
	}
	return string(b)
}

func unhexAll(t testing.TB, in []string) []string {
	var out []string
	for _, s := range in {
		out = append(out, unhex(t, s))
	}
	return out
}

// The 61 stream cases of the published vectors: event contents, number of events and finish_reason.
func TestStreamVectors(t *testing.T) {
	tb := tokenTable(t)
	n := 0
	_, err := vectors.Each("simtok-v0.jsonl", "stream", func(id string, raw []byte) error {
		var c struct {
			Tokens       []uint32 `json:"tokens"`
			StopHex      []string `json:"stop_hex"`
			MaxTokens    *int     `json:"max_tokens"`
			EmitHex      []string `json:"emit_hex"`
			Used         int      `json:"used"`
			FinishReason string   `json:"finish_reason"`
		}
		if err := json.Unmarshal(raw, &c); err != nil {
			return err
		}
		n++
		t.Run(id, func(t *testing.T) {
			maxTokens := len(c.Tokens)
			if c.MaxTokens != nil {
				maxTokens = *c.MaxTokens
			}
			s := New(tb, unhexAll(t, c.StopHex))
			events, reason := drive(s, c.Tokens, maxTokens)
			want := unhexAll(t, c.EmitHex)
			if !reflect.DeepEqual(events, want) {
				t.Errorf("events %q, want %q", events, want)
			}
			if len(events) != c.Used {
				t.Errorf("used %d tokens, want %d", len(events), c.Used)
			}
			if reason != c.FinishReason {
				t.Errorf("finish_reason %q, want %q", reason, c.FinishReason)
			}
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n != 61 {
		t.Fatalf("%d stream cases in the vectors file, want 61", n)
	}
}

// The 34 oracle cases of device-v0.jsonl: the text, finish_reason and completion_tokens that the device sampled, replayed through the
// stream algorithm (the token bytes come from the merges file).
func TestOracleVectors(t *testing.T) {
	tb := tokenTable(t)
	n := 0
	_, err := vectors.Each("device-v0.jsonl", "oracle", func(id string, raw []byte) error {
		var c struct {
			MaxTokens int      `json:"max_tokens"`
			StopHex   []string `json:"stop_hex"`
			Expect    struct {
				Tokens           []uint32 `json:"tokens"`
				TextHex          string   `json:"text_hex"`
				FinishReason     string   `json:"finish_reason"`
				CompletionTokens int      `json:"completion_tokens"`
			} `json:"expect"`
		}
		if err := json.Unmarshal(raw, &c); err != nil {
			return err
		}
		n++
		t.Run(id, func(t *testing.T) {
			s := New(tb, unhexAll(t, c.StopHex))
			events, reason := drive(s, c.Expect.Tokens, c.MaxTokens)
			if got, want := hex.EncodeToString([]byte(strings.Join(events, ""))), c.Expect.TextHex; got != want {
				t.Errorf("text %s, want %s", got, want)
			}
			if reason != c.Expect.FinishReason {
				t.Errorf("finish_reason %q, want %q", reason, c.Expect.FinishReason)
			}
			if len(events) != c.Expect.CompletionTokens || len(events) != len(c.Expect.Tokens) {
				t.Errorf("%d events for %d tokens, completion_tokens %d", len(events), len(c.Expect.Tokens), c.Expect.CompletionTokens)
			}
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n != 34 {
		t.Fatalf("%d oracle cases in the vectors file, want 34", n)
	}
}

// The 115 decode cases: without stop strings, the pushes and the finish give decode_text of all tokens, byte for byte.
func TestDecodeVectors(t *testing.T) {
	tb := tokenTable(t)
	n := 0
	_, err := vectors.Each("simtok-v0.jsonl", "decode", func(id string, raw []byte) error {
		var c struct {
			Tokens   []uint32 `json:"tokens"`
			BytesHex string   `json:"bytes_hex"`
			TextHex  string   `json:"text_hex"`
		}
		if err := json.Unmarshal(raw, &c); err != nil {
			return err
		}
		n++
		t.Run(id, func(t *testing.T) {
			var all []byte
			s := New(tb, nil)
			var text strings.Builder
			for _, tok := range c.Tokens {
				if int(tok) < len(tb) {
					all = append(all, tb[tok]...)
				}
				text.WriteString(s.Push(tok))
			}
			text.WriteString(s.Finish())
			if got := hex.EncodeToString(all); got != c.BytesHex {
				t.Errorf("table bytes %s, want %s", got, c.BytesHex)
			}
			if got := hex.EncodeToString([]byte(text.String())); got != c.TextHex {
				t.Errorf("stream text %s, want %s", got, c.TextHex)
			}
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n != 115 {
		t.Fatalf("%d decode cases in the vectors file, want 115", n)
	}
}

// The 878 utf8 cases drive the decoder alone: every state of the WHATWG decoder, the maximal-subpart rule.
func TestUTF8Vectors(t *testing.T) {
	n := 0
	_, err := vectors.Each("simtok-v0.jsonl", "utf8", func(id string, raw []byte) error {
		var c struct {
			BytesHex string `json:"bytes_hex"`
			TextHex  string `json:"text_hex"`
		}
		if err := json.Unmarshal(raw, &c); err != nil {
			return err
		}
		n++
		in := unhex(t, c.BytesHex)
		var d utf8Decoder
		d.reset()
		var out []byte
		for i := 0; i < len(in); i++ {
			out = d.push(out, in[i])
		}
		if d.eof() {
			out = append(out, "\uFFFD"...)
		}
		if got := hex.EncodeToString(out); got != c.TextHex {
			t.Errorf("%s: decoded %s, want %s (input %s)", id, got, c.TextHex, c.BytesHex)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n != 878 {
		t.Fatalf("%d utf8 cases in the vectors file, want 878", n)
	}
}

// The worked examples of openai-subset.md Sections 8.4 and 18.1 (tokens of the public dev salt): token ids, event contents,
// finish_reason. E7 is the hypothetical one.
func TestCardExamples(t *testing.T) {
	tb := tokenTable(t)
	cases := []struct {
		name      string
		tokens    []uint32
		stops     []string
		maxTokens int
		events    []string
		reason    string
	}{
		{"E1 split character", []uint32{20548, 1633, 165, 4022}, nil, 4, []string{"下淚", "", "愕", " wa"}, "length"},
		{"E2 max_tokens inside a character", []uint32{20548, 1633}, nil, 2, []string{"下淚", "\uFFFD"}, "length"},
		{"E3 stop across two tokens", []uint32{8475, 26105, 4774}, []string{"re gent"}, 8, []string{"umb", " batt", ""}, "stop"},
		{"E4 held text released at max_tokens", []uint32{8475, 26105}, []string{" battre!"}, 2, []string{"umb", " battre"}, "length"},
		{"E5 earliest start wins", []uint32{8475, 26105}, []string{"e", "umb b"}, 8, []string{"", ""}, "stop"},
		{"E6 stop ends inside a split character", []uint32{20548, 1633, 165}, []string{"淚愕"}, 6, []string{"下", "", ""}, "stop"},
		{"E7 EOS inside a character", []uint32{20548, 1633, eos}, nil, 4, []string{"下淚", "", "\uFFFD"}, "stop"},
		{"18.1 two messages", []uint32{17914, 6084, 1705, 18294, 15705}, nil, 5, []string{" vap", "nya", "tes", " Fragen", " possesses"}, "length"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			events, reason := drive(New(tb, c.stops), c.tokens, c.maxTokens)
			if !reflect.DeepEqual(events, c.events) {
				t.Errorf("events %q, want %q", events, c.events)
			}
			if reason != c.reason {
				t.Errorf("finish_reason %q, want %q", reason, c.reason)
			}
		})
	}
}

// bt makes the token ids of a byte string: the single-byte token of byte b is 16+b.
func bt(s string) []uint32 {
	var out []uint32
	for i := 0; i < len(s); i++ {
		out = append(out, 16+uint32(s[i]))
	}
	return out
}

func TestStreamSemantics(t *testing.T) {
	tb := tokenTable(t)

	t.Run("nothing after a stop", func(t *testing.T) {
		s := New(tb, []string{"bc"})
		got := []string{s.Push(16 + 'a'), s.Push(16 + 'b'), s.Push(16 + 'c')}
		if !reflect.DeepEqual(got, []string{"a", "", ""}) || !s.Stopped() {
			t.Fatalf("pushes %q stopped=%v", got, s.Stopped())
		}
		if s.Push(16+'z') != "" || s.Finish() != "" {
			t.Error("a stopped stream returned text")
		}
	})
	t.Run("stop drops the held bytes after the cut", func(t *testing.T) {
		// Token 300 has the bytes of "xy" followed by the first two bytes of a three-byte character. With the stop string "y" it
		// releases "x", ends the generation, and the incomplete character after the cut is dropped: finish adds no U+FFFD.
		custom := make([][]byte, 301)
		custom[300] = []byte("xy\xe6\x84")
		s := New(custom, []string{"y"})
		if out := s.Push(300); out != "x" || !s.Stopped() {
			t.Fatalf("push returned %q stopped=%v", out, s.Stopped())
		}
		if f := s.Finish(); f != "" {
			t.Errorf("finish after a stop returned %q", f)
		}
	})
	t.Run("nothing after finish", func(t *testing.T) {
		s := New(tb, nil)
		s.Push(16 + 0xE6)
		if got := s.Finish(); got != "\uFFFD" {
			t.Fatalf("finish returned %q, want U+FFFD for the held bytes", got)
		}
		if s.Push(16+'a') != "" || s.Finish() != "" {
			t.Error("a finished stream returned text")
		}
	})
	t.Run("finish releases held text", func(t *testing.T) {
		s := New(tb, []string{"abc"})
		got := []string{s.Push(16 + 'x'), s.Push(16 + 'a'), s.Push(16 + 'b'), s.Finish()}
		if !reflect.DeepEqual(got, []string{"x", "", "", "ab"}) {
			t.Fatalf("got %q", got)
		}
	})
	t.Run("special and unknown ids feed no bytes", func(t *testing.T) {
		s := New(tb, nil)
		for _, tok := range []uint32{0, 1, 3, 4, 5, 6, 7, 15, 32768, 1 << 31, 1<<32 - 1} {
			if got := s.Push(tok); got != "" {
				t.Errorf("token %d returned %q", tok, got)
			}
		}
		if got := s.Push(16 + 'a'); got != "a" {
			t.Errorf("a byte token after them returned %q", got)
		}
	})
	t.Run("an empty stop string is ignored", func(t *testing.T) {
		s := New(tb, []string{"", "q"})
		if got := s.Push(16 + 'a'); got != "a" || s.Stopped() {
			t.Fatalf("got %q stopped=%v", got, s.Stopped())
		}
	})
	t.Run("a stop string with U+FFFD", func(t *testing.T) {
		s := New(tb, []string{"a\uFFFDb"})
		var got []string
		for _, tok := range bt("a\xffb") { // 0xFF is ill-formed and becomes U+FFFD
			got = append(got, s.Push(tok))
		}
		if !reflect.DeepEqual(got, []string{"", "", ""}) || !s.Stopped() {
			t.Fatalf("pushes %q stopped=%v", got, s.Stopped())
		}
	})
	t.Run("overlapping stop strings, different ends", func(t *testing.T) {
		// stop strings "c" and "bc" with tokens a b c: the generation ends at c with the text "a".
		s := New(tb, []string{"c", "bc"})
		events, reason := drive(s, bt("abcd"), 10)
		if !reflect.DeepEqual(events, []string{"a", "", ""}) || reason != "stop" {
			t.Fatalf("events %q reason %q", events, reason)
		}
		// "abc" and "bcd" with tokens a b c d: abc completes at c (text empty); bcd never counts.
		s = New(tb, []string{"abc", "bcd"})
		events, reason = drive(s, bt("abcd"), 10)
		if !reflect.DeepEqual(events, []string{"", "", ""}) || reason != "stop" {
			t.Fatalf("events %q reason %q", events, reason)
		}
	})
	t.Run("stop completes with the max_tokens-th token", func(t *testing.T) {
		s := New(tb, []string{"bc"})
		events, reason := drive(s, bt("abc"), 3)
		if !reflect.DeepEqual(events, []string{"a", "", ""}) || reason != "stop" {
			t.Fatalf("events %q reason %q", events, reason)
		}
	})
	t.Run("EOS is the max_tokens-th token", func(t *testing.T) {
		toks := append(bt("ab"), eos)
		events, reason := drive(New(tb, nil), toks, 3)
		if !reflect.DeepEqual(events, []string{"a", "b", ""}) || reason != "stop" {
			t.Fatalf("events %q reason %q", events, reason)
		}
	})
	t.Run("factory", func(t *testing.T) {
		mk := Factory(tb)
		s1, s2 := mk([]string{"b"}), mk(nil)
		if s1.Push(16+'a') != "a" || s1.Push(16+'b') != "" || !s1.Stopped() || s2.Stopped() {
			t.Error("streams of one factory are not independent")
		}
	})
}

// randCase is one random generation: tokens (byte tokens, fragments of multi-byte characters, merge tokens, EOS, other special
// tokens), the number max_tokens, and 0 to 4 stop strings (substrings of the generated text, or random short strings).
type randCase struct {
	tokens    []uint32
	stops     []string
	maxTokens int
}

var runePool = []rune{'a', 'b', 'e', ' ', 'é', 'ß', 'я', '下', '淚', '愕', '😀', '𝔸', '\uFFFD', '。', '\n'}

func makeCase(rng *rand.Rand, lib *streamref.Lib, tb [][]byte) randCase {
	n := 1 + rng.Intn(40)
	var tokens []uint32
	for len(tokens) < n {
		switch r := rng.Intn(100); {
		case r < 30:
			tokens = append(tokens, 16+0x20+uint32(rng.Intn(0x5F))) // printable ASCII
		case r < 40:
			tokens = append(tokens, 16+uint32(rng.Intn(256))) // any byte
		case r < 70: // a character as byte tokens, sometimes cut short
			enc := []byte(string(runePool[rng.Intn(len(runePool))]))
			if len(enc) > 1 && rng.Intn(10) == 0 {
				enc = enc[:1+rng.Intn(len(enc)-1)]
			}
			for _, b := range enc {
				tokens = append(tokens, 16+uint32(b))
			}
		case r < 94:
			tokens = append(tokens, 272+uint32(rng.Intn(32768-272))) // a merge token
		case r < 97:
			tokens = append(tokens, eos)
		default:
			tokens = append(tokens, uint32(rng.Intn(16))) // a special token (EOS included)
		}
	}
	var raw []byte
	for _, tok := range tokens {
		raw = append(raw, tb[tok]...)
	}
	text := []rune(string(lib.Utf8Decode(raw)))
	c := randCase{tokens: tokens, maxTokens: 1 + rng.Intn(len(tokens)+3)}
	for k := rng.Intn(5); k > 0; k-- {
		var stop string
		if len(text) > 0 && rng.Intn(10) < 6 {
			a := rng.Intn(len(text))
			stop = string(text[a:min(len(text), a+1+rng.Intn(10))])
		} else {
			var sb strings.Builder
			for j := 1 + rng.Intn(4); j > 0; j-- {
				sb.WriteRune(runePool[rng.Intn(len(runePool))])
			}
			stop = sb.String()
		}
		for len(stop) > 32 {
			_, size := utf8.DecodeLastRuneInString(stop)
			stop = stop[:len(stop)-size]
		}
		if stop != "" {
			c.stops = append(c.stops, stop)
		}
	}
	return c
}

// compare runs one case through the Go stream and through the stream of libsimtok and returns a description of the first difference,
// or "" if event for event, stop flag for stop flag and finish for finish they agree.
func compare(lib *streamref.Lib, tb [][]byte, c randCase) string {
	ref, err := lib.NewStream(c.stops)
	if err != nil {
		return "library refuses the stop strings: " + err.Error()
	}
	defer ref.Close()
	got := New(tb, c.stops)
	for i, tok := range c.tokens {
		if tok == eos {
			if g, w := got.Finish(), ref.Finish(); g != w {
				return fmt.Sprintf("finish at EOS (token %d): got %q want %q", i, g, w)
			}
			return ""
		}
		g, w := got.Push(tok), ref.Push(tok)
		if g != w || got.Stopped() != ref.Stopped() {
			return fmt.Sprintf("push %d (token %d): got %q stopped=%v, want %q stopped=%v", i, tok, g, got.Stopped(), w, ref.Stopped())
		}
		if got.Stopped() {
			if g, w := got.Finish(), ref.Finish(); g != "" || w != "" {
				return fmt.Sprintf("finish after a stop: got %q want %q", g, w)
			}
			return ""
		}
		if i+1 == c.maxTokens {
			if g, w := got.Finish(), ref.Finish(); g != w {
				return fmt.Sprintf("finish at max_tokens: got %q want %q", g, w)
			}
			return ""
		}
	}
	if g, w := got.Finish(), ref.Finish(); g != w {
		return fmt.Sprintf("finish after the last token: got %q want %q", g, w)
	}
	return ""
}

// The stream of this package against the stream of libsimtok on random generations. The two are independent implementations of
// tokenizer.md Section 6.2; a difference in one event of one case fails the test and prints the case.
func TestDifferentialLibsimtok(t *testing.T) {
	tb := tokenTable(t)
	lib := refLib(t)
	cases := 100_000
	if testing.Short() {
		cases = 5_000
	}
	stopped, withStops := 0, 0
	for i := 0; i < cases; i++ {
		rng := rand.New(rand.NewSource(int64(i) + 1))
		c := makeCase(rng, lib, tb)
		if msg := compare(lib, tb, c); msg != "" {
			t.Fatalf("case %d (seed %d): %s\n tokens %v\n stops %q max_tokens %d", i, i+1, msg, c.tokens, c.stops, c.maxTokens)
		}
		if len(c.stops) > 0 {
			withStops++
			s := New(tb, c.stops)
			if _, reason := drive(s, c.tokens, c.maxTokens); reason == "stop" && s.Stopped() {
				stopped++
			}
		}
	}
	t.Logf("%d cases, %d with stop strings, %d of them ended on a stop string", cases, withStops, stopped)
	if withStops < cases/2 || stopped < cases/20 {
		t.Errorf("the random cases do not exercise stop strings enough (%d with stops, %d stopped)", withStops, stopped)
	}
}

// Every byte string over the interesting bytes of the decoder, up to length 4, through the decoder alone and through the library.
func TestUTF8DecoderExhaustive(t *testing.T) {
	lib := refLib(t)
	alphabet := []byte{0x00, 0x41, 0x7F, 0x80, 0x8F, 0x90, 0x9F, 0xA0, 0xBF, 0xC0, 0xC1, 0xC2, 0xDF, 0xE0, 0xE1, 0xEC, 0xED, 0xEE, 0xEF, 0xF0, 0xF1, 0xF3, 0xF4, 0xF5, 0xFF}
	if testing.Short() {
		alphabet = []byte{0x41, 0x80, 0xA0, 0xC2, 0xE0, 0xED, 0xF0, 0xF4, 0xFF}
	}
	var in []byte
	var rec func(depth int)
	count := 0
	rec = func(depth int) {
		var d utf8Decoder
		d.reset()
		var out []byte
		for _, b := range in {
			out = d.push(out, b)
		}
		if d.eof() {
			out = append(out, "\uFFFD"...)
		}
		if want := lib.Utf8Decode(in); string(out) != string(want) {
			t.Fatalf("input % x: decoder gave % x, library % x", in, out, want)
		}
		count++
		if depth == 4 {
			return
		}
		for _, b := range alphabet {
			in = append(in, b)
			rec(depth + 1)
			in = in[:len(in)-1]
		}
	}
	rec(0)
	t.Logf("%d byte strings compared", count)
}

// FuzzStreamDifferential feeds the Go stream and the stream of libsimtok the same generation: tokData gives byte tokens (a zero
// byte is the EOS token), stopData the stop strings (separated by 0xFF bytes; the ones that are not valid UTF-8 of 1 to 32 bytes are
// dropped), maxTok is max_tokens (0 means never). Run: go test -run='^$' -fuzz=FuzzStreamDifferential -fuzztime=30s ./internal/textstream
func FuzzStreamDifferential(f *testing.F) {
	f.Add([]byte("hello\xe4\xb8\x8b\xe6\xb7\x9a world"), []byte("o\xe4\xb8\x8b"), uint8(0))
	f.Add([]byte("\xe6\x84\x95\x00"), []byte("\xe6\x84\x95\xffab"), uint8(2))
	f.Fuzz(func(t *testing.T, tokData, stopData []byte, maxTok uint8) {
		tb := tokenTable(t)
		lib := refLib(t)
		var c randCase
		for _, b := range tokData {
			if b == 0 {
				c.tokens = append(c.tokens, eos)
			} else {
				c.tokens = append(c.tokens, 16+uint32(b))
			}
		}
		for _, s := range strings.Split(string(stopData), "\xff") {
			if len(s) >= 1 && len(s) <= 32 && utf8.ValidString(s) && len(c.stops) < 4 {
				c.stops = append(c.stops, s)
			}
		}
		c.maxTokens = int(maxTok)
		if c.maxTokens == 0 {
			c.maxTokens = 1 << 30
		}
		if msg := compare(lib, tb, c); msg != "" {
			t.Fatalf("%s\n tokens %v stops %q max_tokens %d", msg, c.tokens, c.stops, c.maxTokens)
		}
	})
}
