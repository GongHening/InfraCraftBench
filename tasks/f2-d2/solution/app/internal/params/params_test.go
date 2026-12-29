// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package params

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"f2ref"
)

// mutated returns params.json after fn has changed its generic form.
func mutated(t *testing.T, fn func(m map[string]any)) []byte {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(f2ref.ParamsJSON, &m); err != nil {
		t.Fatalf("params.json is not a JSON object: %v", err)
	}
	fn(m)
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// del removes the value at a dotted path ("limits.max_in_flight") and reports whether it was there.
func del(m map[string]any, path string) bool {
	keys := strings.Split(path, ".")
	for _, k := range keys[:len(keys)-1] {
		next, ok := m[k].(map[string]any)
		if !ok {
			return false
		}
		m = next
	}
	last := keys[len(keys)-1]
	_, ok := m[last]
	delete(m, last)
	return ok
}

// set stores v at a dotted path whose parents exist.
func set(t *testing.T, m map[string]any, path string, v any) {
	t.Helper()
	keys := strings.Split(path, ".")
	for _, k := range keys[:len(keys)-1] {
		next, ok := m[k].(map[string]any)
		if !ok {
			t.Fatalf("no object at %q of %q", k, path)
		}
		m = next
	}
	m[keys[len(keys)-1]] = v
}

// Check the embedded params.json against this task's single-host settings.
func TestGolden(t *testing.T) {
	got, err := Load(f2ref.ParamsJSON)
	if err != nil {
		t.Fatalf("Load(params.json): %v", err)
	}
	want := &Params{
		Task:    "F2-D2",
		Variant: "p000",
		Model:   Model{ID: "sim-7b-v1"},
		Limits: Limits{
			MaxInFlight: 256, MaxTokensDefault: 256, MaxTokensMax: 4096,
			MaxStopStrings: 4, MaxStopBytes: 32, MaxBodyBytes: 4194304,
		},
		Headers: Headers{RequestID: "X-IDD-Request-Id"},
		Errors:  Errors{Overloaded: "overloaded", Internal: "internal_error"},
		Observability: Observability{
			MetricPrefix:      "llm_",
			Labels:            map[string]string{"model": "model", "code": "code", "tenant": "tenant", "state": "state"},
			UnknownModelLabel: "unknown",
		},
		Admin:    Admin{Prefix: "/admin/v1"},
		Reserved: Reserved{Ports: []int{7070, 7071, 9464}, TagPrefixes: []string{"sys:", "spec:"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Load(params.json) =\n%+v\nwant\n%+v", got, want)
	}
}

// Missing keys are named, all of them in one error.
func TestMissingKeyNamed(t *testing.T) {
	raw := mutated(t, func(m map[string]any) {
		for _, p := range []string{"limits.max_in_flight", "observability.labels.code"} {
			if !del(m, p) {
				t.Fatalf("params.json has no %s", p)
			}
		}
	})
	_, err := Load(raw)
	if err == nil {
		t.Fatal("Load succeeded without limits.max_in_flight and observability.labels.code")
	}
	for _, key := range []string{"limits.max_in_flight", "observability.labels.code"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error %q does not name %s", err, key)
		}
	}
}

// Every required key, taken away on its own, makes Load fail and is the one that is named.
func TestEachRequiredKeyNamed(t *testing.T) {
	keys := []string{
		"task", "variant", "model.id",
		"limits.max_in_flight", "limits.max_tokens_default", "limits.max_tokens_max", "limits.max_stop_strings",
		"limits.max_stop_bytes", "limits.max_body_bytes",
		"headers.request_id", "errors.overloaded", "errors.internal",
		"observability.metric_prefix", "observability.labels.model", "observability.labels.code",
		"observability.unknown_model_label", "admin.prefix", "reserved.ports", "reserved.tag_prefixes",
	}
	for _, key := range keys {
		t.Run(key, func(t *testing.T) {
			raw := mutated(t, func(m map[string]any) {
				if !del(m, key) {
					t.Fatalf("params.json has no %s", key)
				}
			})
			_, err := Load(raw)
			if err == nil {
				t.Fatalf("Load succeeded without %s", key)
			}
			if !strings.Contains(err.Error(), key) {
				t.Errorf("error %q does not name %s", err, key)
			}
		})
	}
}

// A required key with a zero value counts as missing.
func TestZeroValueIsMissing(t *testing.T) {
	raw := mutated(t, func(m map[string]any) {
		set(t, m, "limits.max_body_bytes", 0)
		set(t, m, "errors.internal", "")
		set(t, m, "reserved.ports", []int{})
		set(t, m, "admin.prefix", "admin/v1") // must start with a slash
	})
	_, err := Load(raw)
	if err == nil {
		t.Fatal("Load accepted zero values")
	}
	for _, key := range []string{"limits.max_body_bytes", "errors.internal", "reserved.ports", "admin.prefix"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error %q does not name %s", err, key)
		}
	}
}

// Unknown keys are ignored, and so are the keys of the real file that the server does not read.
func TestUnknownKeysIgnored(t *testing.T) {
	want, err := Load(f2ref.ParamsJSON)
	if err != nil {
		t.Fatal(err)
	}
	raw := mutated(t, func(m map[string]any) {
		m["something_new"] = map[string]any{"a": 1}
		set(t, m, "limits.something_new", "x")
		set(t, m, "observability.labels.extra", "extra")
		if !del(m, "platform") || !del(m, "device") {
			t.Fatal("params.json has no platform or device")
		}
	})
	got, err := Load(raw)
	if err != nil {
		t.Fatalf("Load with unknown keys and without platform and device: %v", err)
	}
	want.Observability.Labels["extra"] = "extra"
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Load =\n%+v\nwant\n%+v", got, want)
	}
}

// A value of the wrong type is an error, and not a silent zero.
func TestWrongType(t *testing.T) {
	raw := mutated(t, func(m map[string]any) { set(t, m, "limits.max_in_flight", "256") })
	_, err := Load(raw)
	if err == nil {
		t.Fatal("Load accepted max_in_flight as a string")
	}
	if !strings.Contains(err.Error(), "max_in_flight") {
		t.Errorf("error %q does not name max_in_flight", err)
	}
	if _, err := Load([]byte("[]")); err == nil {
		t.Error("Load accepted a JSON array")
	}
	if _, err := Load([]byte("")); err == nil {
		t.Error("Load accepted an empty input")
	}
}
