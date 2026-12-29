// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"os"
	"path/filepath"
	"testing"
)

func writeConfig(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	key := filepath.Join(dir, "operator.key")
	if err := os.WriteFile(key, []byte("operator-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(dir, "drctl.json")
	body := `{"format":"twl-drctl-config-v1","regions":{"east":{"admin":"http://127.0.0.1:9"},"west":{"admin":"http://127.0.0.1:9"}},"operator_key_file":"` + key + `","timeout_ms":200}`
	if err := os.WriteFile(config, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return config
}

func TestUsageErrors(t *testing.T) {
	config := writeConfig(t)
	cases := [][]string{
		{},
		{"status"},
		{"--config", config, "bogus"},
		{"--config", config, "failover", "--to", "west"},
		{"--config", config, "switchover", "--to", "north"},
		{"--config", config, "conflicts"},
	}
	for _, args := range cases {
		if code := run(args); code != exitUsage {
			t.Errorf("run(%v) = %d, want %d", args, code, exitUsage)
		}
	}
}

func TestConfigRejectsUnknownFields(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(path, []byte(`{"format":"twl-drctl-config-v1","extra":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig(path); err == nil {
		t.Fatal("unknown fields must be rejected")
	}
}

func TestEpochComparisonIsExact(t *testing.T) {
	if !epochGreater("18446744073709551615", "18446744073709551614") {
		t.Fatal("epochs near 2^64 must compare exactly")
	}
	if epochGreater("9007199254740992", "9007199254740993") {
		t.Fatal("epochs above 2^53 must compare exactly")
	}
}

func TestStatusUnreachable(t *testing.T) {
	config := writeConfig(t)
	if code := run([]string{"--config", config, "status", "--json"}); code != exitUnreachable {
		t.Fatalf("status with no reachable region = %d, want %d", code, exitUnreachable)
	}
}
