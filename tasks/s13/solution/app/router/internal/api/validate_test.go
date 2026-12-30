// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func TestValidateKeepsInt64Seed(t *testing.T) {
	v, err := validate([]byte(`{"model":"sim-7b","messages":[{"role":"user","content":"x"}],"seed":-9223372036854775808}`))
	if err != nil {
		t.Fatal(err)
	}
	if v.seed != -9223372036854775808 {
		t.Fatalf("seed %d", v.seed)
	}
	if v.maxTokens != 64 || v.topP != 1 || v.temperature != 0 {
		t.Fatalf("defaults %+v", v)
	}
}

func TestValidateRejects(t *testing.T) {
	bad := []string{
		`{"model":"sim-7b","messages":[]}`,
		`{"model":"sim-7b","messages":[{"role":"robot","content":"x"}]}`,
		`{"model":"sim-7b","messages":[{"role":"user","content":"x"}],"max_tokens":0}`,
		`{"model":"sim-7b","messages":[{"role":"user","content":"x"}],"seed":9223372036854775808}`,
		`{"model":"sim-7b","messages":[{"role":"user","content":"x"}],"seed":"7"}`,
		`{"model":"sim-7b","messages":[{"role":"user","content":"x"}],"stop":["a","b","c","d","e"]}`,
		`{"model":"sim-7b","messages":[{"role":"user","content":"x"}],"temperature":3}`,
		`{"model":"sim-7b","messages":[{"role":"user","content":"x"}]} {}`,
	}
	for _, body := range bad {
		if _, err := validate([]byte(body)); err == nil {
			t.Errorf("accepted %s", body)
		}
	}
}

func TestParseStopsString(t *testing.T) {
	stops, err := parseStops([]byte(`"zz"`))
	if err != nil || len(stops) != 1 || stops[0] != "zz" {
		t.Fatalf("%v %v", stops, err)
	}
}

func TestRepeatedStopsCountOnce(t *testing.T) {
	stops, err := parseStops([]byte(`["a","b","a","a","a"]`))
	if err != nil || len(stops) != 2 || stops[0] != "a" || stops[1] != "b" {
		t.Fatalf("%v %v", stops, err)
	}
}

func TestValidateRejectsInvalidUTF8(t *testing.T) {
	body := `{"model":"sim-7b","messages":[{"role":"user","content":"x"}],"stop":"%s"}`
	if _, err := validate([]byte(fmt.Sprintf(body, "\u00e9"))); err != nil {
		t.Fatal(err)
	}
	if _, err := validate([]byte(fmt.Sprintf(body, "\xff"))); err == nil {
		t.Fatal("accepted a stop string that is not UTF-8")
	}
}

func TestHeaderGrammars(t *testing.T) {
	r := &http.Request{Header: http.Header{}}
	if value, err := optionalHeader(r, "Idempotency-Key", keyPattern); value != "" || err != nil {
		t.Fatalf("absent header: %q, %v", value, err)
	}
	for value, valid := range map[string]bool{
		"k-1.a:b_C": true, strings.Repeat("k", 128): true,
		strings.Repeat("k", 129): false, "a/b": false, "a b": false, "k\u00e9": false,
	} {
		r.Header.Set("Idempotency-Key", value)
		if _, err := optionalHeader(r, "Idempotency-Key", keyPattern); (err == nil) != valid {
			t.Errorf("%q: %v", value, err)
		}
	}
}
