// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package simtok

import (
	"os"
	"reflect"
	"testing"
)

func pieces(text string) []string {
	var out []string
	for _, p := range Pretokenize([]byte(text)) {
		out = append(out, string(p))
	}
	return out
}

func TestPretokenizeCardExamples(t *testing.T) {
	cases := map[string][]string{
		"Hello, world!": {"Hello", ",", " world", "!"},
		"a  b":          {"a", " ", " b"},
		"x = 12345":     {"x", " =", " 123", "45"},
		"a\n b":         {"a", "\n", " b"},
		"end \n\n":      {"end", " \n\n"},
		"naïve":         {"na", "ï", "ve"},
		"1,000.5":       {"1", ",", "000", ".", "5"},
	}
	for text, want := range cases {
		if got := pieces(text); !reflect.DeepEqual(got, want) {
			t.Errorf("Pretokenize(%q) = %q, want %q", text, got, want)
		}
	}
}

func TestPretokenizeLengthCap(t *testing.T) {
	long := make([]byte, 150)
	for i := range long {
		long[i] = 'a'
	}
	got := Pretokenize(long)
	if len(got) != 3 || len(got[0]) != 64 || len(got[1]) != 64 || len(got[2]) != 22 {
		t.Fatalf("cap pieces: %d", len(got))
	}
}

func TestEncodeChatExample(t *testing.T) {
	path := os.Getenv("HALYARD_SIMTOK_MERGES")
	if path == "" {
		path = "/opt/infracraftbench/share/simtok-v0.merges"
	}
	if _, err := os.Stat(path); err != nil {
		t.Skip("simtok merges file not provisioned")
	}
	tok, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := tok.Encode([]byte("Hi")); !reflect.DeepEqual(got, []uint32{88, 121}) {
		t.Fatalf("Encode(Hi) = %v", got)
	}
	if got := tok.Encode([]byte("<|end|>")); len(got) == 0 || got[0] < 16 {
		t.Fatalf("special-token text must encode as ordinary bytes: %v", got)
	}
}
