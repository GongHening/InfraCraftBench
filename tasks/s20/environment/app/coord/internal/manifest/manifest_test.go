// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package manifest

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeShard(t *testing.T, path string, records [][]byte) (string, int64) {
	t.Helper()
	data := []byte("WRS1")
	data = binary.LittleEndian.AppendUint32(data, 1)
	data = binary.LittleEndian.AppendUint64(data, uint64(len(records)))
	for _, r := range records {
		data = binary.LittleEndian.AppendUint32(data, uint32(len(r)))
		data = binary.LittleEndian.AppendUint32(data, crc32.ChecksumIEEE(r))
		data = append(data, r...)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), int64(len(data))
}

func fixture(t *testing.T, mutate func(m map[string]any)) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "tokenizer"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "tokenizer", "vocab.tsv"), []byte("0\tspecial\tPAD\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var sources []any
	for _, name := range []string{"web", "books"} {
		var shards []any
		for _, shard := range []string{name + "-00001", name + "-00000"} {
			rel := "sources/" + name + "/" + shard + ".wrs"
			sum, size := writeShard(t, filepath.Join(root, rel), [][]byte{[]byte("doc " + shard), {}})
			shards = append(shards, map[string]any{"name": shard, "path": rel, "sha256": sum, "bytes": size, "records": 2})
		}
		sources = append(sources, map[string]any{"name": name, "shards": shards})
	}
	m := map[string]any{
		"format":    "wren-corpus-v1",
		"tokenizer": map[string]any{"format": "wren-tok-v2", "vocab": "tokenizer/vocab.tsv", "vocab_size": 4096},
		"sources":   sources,
	}
	if mutate != nil {
		mutate(m)
	}
	raw, _ := json.Marshal(m)
	if err := os.WriteFile(filepath.Join(root, "dataset.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	return root
}

func TestLoadAndVerify(t *testing.T) {
	m, err := Load(fixture(t, nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.VerifyFiles(); err != nil {
		t.Fatal(err)
	}
	if m.TotalShards() != 4 || len(m.SHA256) != 64 {
		t.Fatalf("unexpected manifest summary %d %q", m.TotalShards(), m.SHA256)
	}
	if _, ok := m.SourceIndex("web"); !ok {
		t.Fatal("web source missing")
	}
}

func TestRejectsDuplicateShardName(t *testing.T) {
	root := fixture(t, func(m map[string]any) {
		shards := m["sources"].([]any)[0].(map[string]any)["shards"].([]any)
		shards[1].(map[string]any)["name"] = shards[0].(map[string]any)["name"]
	})
	_, err := Load(root)
	if err == nil || !strings.HasPrefix(err.Error(), "INVALID_MANIFEST: ") {
		t.Fatalf("expected INVALID_MANIFEST, got %v", err)
	}
}

func TestDetectsDigestMismatch(t *testing.T) {
	root := fixture(t, func(m map[string]any) {
		shards := m["sources"].([]any)[1].(map[string]any)["shards"].([]any)
		shards[0].(map[string]any)["sha256"] = strings.Repeat("0", 64)
	})
	m, err := Load(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.VerifyFiles(); err == nil || !strings.Contains(err.Error(), "INVALID_MANIFEST") {
		t.Fatalf("expected digest failure, got %v", err)
	}
}

func TestRejectsEscapingPath(t *testing.T) {
	root := fixture(t, func(m map[string]any) {
		shards := m["sources"].([]any)[0].(map[string]any)["shards"].([]any)
		shards[0].(map[string]any)["path"] = "../outside.wrs"
	})
	if _, err := Load(root); err == nil {
		t.Fatal("escaping path accepted")
	}
}
