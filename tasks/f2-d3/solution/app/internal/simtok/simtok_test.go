// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package simtok

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"

	"f2ref/internal/shared"
	"f2ref/internal/simtok/vectors"
)

var (
	loadOnce sync.Once
	loaded   *Tokenizer
	loadErr  error
	mergesFn string
)

// tok is the tokenizer of the task package's merges file, loaded once for the whole test binary.
func tok(t testing.TB) *Tokenizer {
	t.Helper()
	loadOnce.Do(func() {
		mergesFn, loadErr = vectors.Path("simtok-v0.merges")
		if loadErr == nil {
			loaded, loadErr = Load(mergesFn)
		}
	})
	if loadErr != nil {
		t.Fatalf("load: %v", loadErr)
	}
	return loaded
}

type chatMsg struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

func toShared(in []chatMsg) []shared.Message {
	out := make([]shared.Message, len(in))
	for i, m := range in {
		out[i] = shared.Message{Role: m.Role, Content: m.Content}
	}
	return out
}

func TestFingerprintAndSize(t *testing.T) {
	tk := tok(t)
	if got, want := tk.Fingerprint(), uint64(0x819c0d4ed7d64999); got != want {
		t.Errorf("fingerprint %016x, want %016x", got, want)
	}
	if tk.VocabSize() != 32768 {
		t.Errorf("vocab size %d, want 32768", tk.VocabSize())
	}
	// The vectors header names the same fingerprint and the digest of the merges file.
	hdr, err := vectors.Each("simtok-v0.jsonl", "none", func(string, []byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if hdr.VocabFingerprint != "819c0d4ed7d64999" {
		t.Errorf("vectors header fingerprint %q", hdr.VocabFingerprint)
	}
	raw, err := os.ReadFile(mergesFn)
	if err != nil {
		t.Fatal(err)
	}
	if sum := sha256.Sum256(raw); hex.EncodeToString(sum[:]) != hdr.MergesSHA256 {
		t.Errorf("merges file sha256 %x, vectors header says %s", sum, hdr.MergesSHA256)
	}
}

func TestEncodeChatHi(t *testing.T) {
	got, err := tok(t).EncodeChat([]shared.Message{{Role: "user", Content: "Hi"}})
	if err != nil {
		t.Fatal(err)
	}
	if want := []uint32{1, 5, 88, 121, 7, 6}; !reflect.DeepEqual(got, want) {
		t.Errorf("encode_chat([user Hi]) = %v, want %v", got, want)
	}
	// openai-subset.md Section 18.1: two messages are 17 prompt tokens (11 content tokens and the 2k+2 = 6 of the template).
	got, err = tok(t).EncodeChat([]shared.Message{{Role: "system", Content: "Answer briefly."}, {Role: "user", Content: "What is 2 + 2?"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 17 {
		t.Errorf("section 18.1 prompt has %d tokens, want 17", len(got))
	}
}

// The 27 chat vectors: the tokens and prompt_tokens of encode_chat, including no messages, empty contents and special-token strings.
func TestChatVectors(t *testing.T) {
	tk := tok(t)
	n := 0
	_, err := vectors.Each("simtok-v0.jsonl", "chat", func(id string, raw []byte) error {
		var c struct {
			Messages     []chatMsg `json:"messages"`
			Tokens       []uint32  `json:"tokens"`
			PromptTokens int       `json:"prompt_tokens"`
		}
		if err := json.Unmarshal(raw, &c); err != nil {
			return err
		}
		n++
		t.Run(id, func(t *testing.T) {
			got, err := tk.EncodeChat(toShared(c.Messages))
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, c.Tokens) {
				t.Errorf("tokens differ: got %d tokens, want %d (first difference at %d)", len(got), len(c.Tokens), firstDiff(got, c.Tokens))
			}
			if len(got) != c.PromptTokens {
				t.Errorf("%d tokens, prompt_tokens %d", len(got), c.PromptTokens)
			}
			if want := 2*len(c.Messages) + 2; len(got) < want {
				t.Errorf("%d tokens, fewer than the %d of the template", len(got), want)
			}
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n != 27 {
		t.Fatalf("%d chat cases, want 27", n)
	}
}

func firstDiff(a, b []uint32) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}

// The 9 chat_error vectors: a role other than system, user, assistant is ErrRole (case and spaces matter).
func TestChatErrorVectors(t *testing.T) {
	tk := tok(t)
	n := 0
	_, err := vectors.Each("simtok-v0.jsonl", "chat_error", func(id string, raw []byte) error {
		var c struct {
			Messages []chatMsg `json:"messages"`
		}
		if err := json.Unmarshal(raw, &c); err != nil {
			return err
		}
		n++
		out, err := tk.EncodeChat(toShared(c.Messages))
		if !errors.Is(err, ErrRole) || out != nil {
			t.Errorf("%s: got %v, %v; want ErrRole", id, out, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n != 9 {
		t.Fatalf("%d chat_error cases, want 9", n)
	}
}

// The 171 encode vectors, through the chat template of one user message: encode_chat is [BOS USER] + encode(content) + [END ASSISTANT].
func TestEncodeVectorsThroughChat(t *testing.T) {
	tk := tok(t)
	n := 0
	_, err := vectors.Each("simtok-v0.jsonl", "encode", func(id string, raw []byte) error {
		var c struct {
			InputHex string   `json:"input_hex"`
			Tokens   []uint32 `json:"tokens"`
		}
		if err := json.Unmarshal(raw, &c); err != nil {
			return err
		}
		in, err := hex.DecodeString(c.InputHex)
		if err != nil {
			return err
		}
		n++
		got, err := tk.EncodeChat([]shared.Message{{Role: "user", Content: string(in)}})
		if err != nil {
			t.Errorf("%s: %v", id, err)
			return nil
		}
		want := append(append([]uint32{1, 5}, c.Tokens...), 7, 6)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: input %s: got %v, want %v", id, c.InputHex, got, want)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n != 171 {
		t.Fatalf("%d encode cases, want 171", n)
	}
}

func TestContentWithNULAndBadUTF8(t *testing.T) {
	tk := tok(t)
	// U+0000 is a byte like another (class W): the byte token of 0x00 is 16. The content is passed with its length, not as a C string,
	// so a NUL does not cut it.
	for _, c := range []struct {
		content string
		want    []uint32
	}{
		{"\x00", []uint32{1, 5, 16, 7, 6}},
		{"a\x00b", []uint32{1, 5, 16 + 'a', 16, 16 + 'b', 7, 6}},
		{"\xff", []uint32{1, 5, 16 + 255, 7, 6}}, // not valid UTF-8, tokenized as bytes all the same
		{"", []uint32{1, 5, 7, 6}},
	} {
		got, err := tk.EncodeChat([]shared.Message{{Role: "user", Content: c.content}})
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("content %q: %v, %v; want %v", c.content, got, err, c.want)
		}
	}
}

func TestRoleChecks(t *testing.T) {
	tk := tok(t)
	for _, role := range []string{"system", "user", "assistant"} {
		if _, err := tk.EncodeChat([]shared.Message{{Role: role, Content: "x"}}); err != nil {
			t.Errorf("role %q: %v", role, err)
		}
	}
	for _, role := range []string{"", "tool", "User", "system ", "user\x00x", "user\x00", "\x00", "assistant\x00", "developer", "function"} {
		out, err := tk.EncodeChat([]shared.Message{{Role: "user", Content: "ok"}, {Role: role, Content: "x"}})
		if !errors.Is(err, ErrRole) || out != nil {
			t.Errorf("role %q: got %v, %v; want ErrRole", role, out, err)
		}
	}
	// No message at all: only the template.
	if got, err := tk.EncodeChat(nil); err != nil || !reflect.DeepEqual(got, []uint32{1, 6}) {
		t.Errorf("no messages: %v, %v", got, err)
	}
}

// The byte table: 32768 entries, none for the special tokens, token 16+b is the byte b, and every entry equals the one that the
// merges file gives (computed in Go, without the library).
func TestTokenBytes(t *testing.T) {
	tk := tok(t)
	tb := tk.TokenBytes()
	if len(tb) != 32768 {
		t.Fatalf("%d entries", len(tb))
	}
	for id := 0; id < 16; id++ {
		if tb[id] != nil {
			t.Errorf("special token %d has bytes % x", id, tb[id])
		}
	}
	for b := 0; b < 256; b++ {
		if !reflect.DeepEqual(tb[16+b], []byte{byte(b)}) {
			t.Fatalf("token %d is % x, want the byte %#x", 16+b, tb[16+b], b)
		}
	}
	want, err := vectors.TokenBytes(mergesFn)
	if err != nil {
		t.Fatal(err)
	}
	for id := range want {
		if string(tb[id]) != string(want[id]) || (len(want[id]) == 0) != (tb[id] == nil) {
			t.Fatalf("token %d: library % x, merges file % x", id, tb[id], want[id])
		}
		if cap(tb[id]) != len(tb[id]) {
			t.Fatalf("token %d has spare capacity (%d > %d): an append would reach its neighbour", id, cap(tb[id]), len(tb[id]))
		}
	}
	// Known tokens of the card's examples (openai-subset.md Section 8.4).
	for id, s := range map[int]string{8475: "umb", 26105: " battre", 4022: " wa", 20548: "下淚", 1633: "\xe6\x84", 165: "\x95"} {
		if string(tb[id]) != s {
			t.Errorf("token %d is %q, want %q", id, tb[id], s)
		}
	}
}

// Eight goroutines encode at once (the handle is shared): every result equals the sequential one. Run with -race.
func TestConcurrentEncodeChat(t *testing.T) {
	tk := tok(t)
	var sets [][]shared.Message
	var want [][]uint32
	_, err := vectors.Each("simtok-v0.jsonl", "chat", func(id string, raw []byte) error {
		var c struct {
			Messages []chatMsg `json:"messages"`
		}
		if err := json.Unmarshal(raw, &c); err != nil {
			return err
		}
		m := toShared(c.Messages)
		out, err := tk.EncodeChat(m)
		if err != nil {
			return err
		}
		sets, want = append(sets, m), append(want, out)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	rounds := 40
	if testing.Short() {
		rounds = 8
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				for i := range sets {
					j := (i + g*3 + r) % len(sets)
					got, err := tk.EncodeChat(sets[j])
					if err != nil || !reflect.DeepEqual(got, want[j]) {
						t.Errorf("goroutine %d: set %d: err %v, %d tokens, want %d", g, j, err, len(got), len(want[j]))
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
}

// A prompt longer than the first output buffer is encoded again with the exact size (the call is snprintf-style).
func TestSecondCallForLongPrompts(t *testing.T) {
	tk := tok(t)
	var sb strings.Builder
	for i := 0; i < 3000; i++ {
		sb.WriteString("The quick brown fox, 12345 jumps. ")
	}
	msgs := []shared.Message{{Role: "system", Content: "s"}, {Role: "user", Content: sb.String()}}
	want, err := tk.encodeChat(msgs, 1<<22) // a buffer that is large enough for the first call
	if err != nil || len(want) < 10000 {
		t.Fatalf("reference encoding: %d tokens, %v", len(want), err)
	}
	for _, first := range []int{1, 7, len(want) - 1, len(want), len(want) + 1, firstCap} {
		got, err := tk.encodeChat(msgs, first)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("first buffer %d: %d tokens (want %d), err %v", first, len(got), len(want), err)
		}
	}
	got, err := tk.EncodeChat(msgs)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("EncodeChat: %d tokens (want %d), err %v", len(got), len(want), err)
	}
	// A content of 100000 bytes that BPE hardly merges (lone continuation bytes) gives far more tokens than the first buffer holds.
	big := make([]byte, 100000)
	for i := range big {
		big[i] = byte(0x80 + i%64)
	}
	bigMsgs := []shared.Message{{Role: "user", Content: string(big)}}
	wantBig, err := tk.encodeChat(bigMsgs, 1<<22)
	if err != nil || len(wantBig) <= firstCap {
		t.Fatalf("reference encoding of the lone bytes: %d tokens, %v", len(wantBig), err)
	}
	if got, err := tk.EncodeChat(bigMsgs); err != nil || !reflect.DeepEqual(got, wantBig) {
		t.Errorf("EncodeChat of the lone bytes: %d tokens (want %d), err %v", len(got), len(wantBig), err)
	}
}

func TestLoadErrors(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "missing.merges")); err == nil {
		t.Error("loading a missing file succeeded")
	}
	bad := filepath.Join(t.TempDir(), "bad.merges")
	if err := os.WriteFile(bad, []byte("#simtok v0\nvocab_size 32768\nn_special 16\n1 2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(bad); err == nil {
		t.Error("loading a malformed file succeeded")
	}
	empty := filepath.Join(t.TempDir(), "empty.merges")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(empty); err == nil {
		t.Error("loading an empty file succeeded")
	}
}

func TestCloseIsSafe(t *testing.T) {
	mp, err := vectors.Path("simtok-v0.merges")
	if err != nil {
		t.Fatal(err)
	}
	tk, err := Load(mp)
	if err != nil {
		t.Fatal(err)
	}
	msgs := []shared.Message{{Role: "user", Content: "Hi"}}
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if _, err := tk.EncodeChat(msgs); err != nil {
					if !errors.Is(err, ErrClosed) {
						t.Errorf("unexpected error %v", err)
					}
					return
				}
			}
		}()
	}
	tk.Close() // takes the write lock: running calls finish first, later ones get ErrClosed
	tk.Close() // idempotent
	wg.Wait()
	if _, err := tk.EncodeChat(msgs); !errors.Is(err, ErrClosed) {
		t.Errorf("after Close: %v, want ErrClosed", err)
	}
	if tk.Fingerprint() != 0x819c0d4ed7d64999 || len(tk.TokenBytes()) != 32768 {
		t.Error("the fingerprint or the byte table is gone after Close")
	}
}

// residentKB reads the resident set of this process from /proc.
func residentKB(t *testing.T) int {
	raw, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		t.Skip("no /proc/self/statm")
	}
	f := strings.Fields(string(raw))
	pages, _ := strconv.Atoi(f[1])
	return pages * os.Getpagesize() / 1024
}

// Every call allocates a C buffer; none may be left behind. 800 calls with two contents of 64 KiB would leave 100 MB.
func TestNoLeak(t *testing.T) {
	tk := tok(t)
	content := strings.Repeat("The quick brown fox jumps over the lazy dog. ", 1456) // 64 KiB
	msgs := []shared.Message{{Role: "system", Content: content}, {Role: "user", Content: content}}
	for i := 0; i < 20; i++ { // warm-up: the Go heap and the C allocator reach their steady size
		if _, err := tk.EncodeChat(msgs); err != nil {
			t.Fatal(err)
		}
	}
	before := residentKB(t)
	calls := 800
	if testing.Short() {
		calls = 300
	}
	for i := 0; i < calls; i++ {
		if _, err := tk.EncodeChat(msgs); err != nil {
			t.Fatal(err)
		}
	}
	after := residentKB(t)
	leakKB := calls * 2 * 64 // what leaking every buffer would add
	if grew := after - before; grew > leakKB/4 {
		t.Errorf("resident memory grew by %d KiB over %d calls (a leak of every buffer would be %d KiB)", grew, calls, leakKB)
	} else {
		t.Logf("resident memory changed by %d KiB over %d calls", grew, calls)
	}
}
