// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"fmt"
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
		`{"model":"sim-7b","messages":[{"role":"user","content":"x"}],"stop":["a","b","c","d","e"]}`,
		`{"model":"sim-7b","messages":[{"role":"user","content":"x"}],"temperature":3}`,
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
