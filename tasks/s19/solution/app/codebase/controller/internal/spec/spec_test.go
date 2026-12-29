// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package spec

import (
	"errors"
	"testing"
)

func TestParseAppliesDefaults(t *testing.T) {
	s, err := Parse([]byte(`{"name":"demo","seed":7,"max_steps":10,"micro_batch_size":4,"seq_len":128,"keep_last":3}`))
	if err != nil {
		t.Fatal(err)
	}
	if s.SeqLen != 128 || s.KeepLast != 3 || s.CheckpointEverySeconds != 60 || s.APIVersion != "heron/v1" {
		t.Fatalf("defaults not applied: %+v", s)
	}
	if s.MicroBatches() != 8 {
		t.Fatalf("micro-batches = %d, want 8", s.MicroBatches())
	}
}

func TestParseRejectsUnknownField(t *testing.T) {
	_, err := Parse([]byte(`{"name":"x","seed":1,"max_steps":1,"micro_batch_size":4,"stages":4}`))
	var verr *ValidationError
	if !errors.As(err, &verr) {
		t.Fatalf("expected validation error, got %v", err)
	}
}

func TestParseRejectsTrailingData(t *testing.T) {
	if _, err := Parse([]byte(`{"name":"x","seed":1,"max_steps":1,"micro_batch_size":4} {}`)); err == nil {
		t.Fatal("trailing document accepted")
	}
}

func TestParseRejectsBadRanges(t *testing.T) {
	bodies := []string{
		`{"name":"x","seed":1,"max_steps":0,"micro_batch_size":4}`,
		`{"name":"x","seed":1,"max_steps":5,"micro_batch_size":0}`,
		`{"name":"x","seed":1,"max_steps":5,"micro_batch_size":33}`,
		`{"name":"x","seed":1,"max_steps":5,"micro_batch_size":4,"seq_len":100}`,
		`{"name":"","seed":1,"max_steps":5,"micro_batch_size":4}`,
		`{"name":"x","seed":-1,"max_steps":5,"micro_batch_size":4}`,
		`{"api_version":"heron/v9","name":"x","seed":1,"max_steps":5,"micro_batch_size":4}`,
	}
	for _, body := range bodies {
		if _, err := Parse([]byte(body)); err == nil {
			t.Errorf("accepted invalid spec %s", body)
		}
	}
}

func TestNonDivisorIsRejected(t *testing.T) {
	_, err := Parse([]byte(`{"name":"x","seed":1,"max_steps":5,"micro_batch_size":5,"seq_len":128,"keep_last":3}`))
	if err == nil {
		t.Fatal("legacy non-divisor accepted")
	}
}

func TestRecoveryModes(t *testing.T) {
	const v2 = `{"api_version":"heron/v2","name":"test","seed":12,"max_steps":9,"seq_len":128,"micro_batches":5,"stages":4,"global_batch":32,"checkpoint":{"interval_steps":3,"keep_last":2}`
	for _, tc := range []struct {
		extra string
		mode  string
		valid bool
	}{
		{"", "", true},
		{`,"recovery_mode":"pipeline","schedule":"gpipe"`, "pipeline", true},
		{`,"recovery_mode":"local_stage"`, "local_stage", true},
		{`,"recovery_mode":"local_stage","schedule":"gpipe"`, "", false},
		{`,"recovery_mode":""`, "", false},
		{`,"recovery_mode":null`, "", false},
		{`,"recovery_mode":"unknown"`, "", false},
	} {
		s, err := Parse([]byte(v2 + tc.extra + "}"))
		if (err == nil) != tc.valid || (err == nil && s.Normalized().RecoveryMode != tc.mode) {
			t.Errorf("unexpected recovery mode for %q: %+v, %v", tc.extra, s, err)
		}
	}
	const legacy = `{"name":"test","seed":12,"max_steps":9,"seq_len":128,"micro_batch_size":4,"keep_last":2,"recovery_mode":"local_stage"}`
	if _, err := Parse([]byte(legacy)); err == nil {
		t.Fatal("legacy job accepted v2-only recovery option")
	}
}
