// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package manifest loads and validates wren-corpus-v1 dataset manifests.
package manifest

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

var namePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// Shard is one wren-shard-v1 file. Index is the shard's position used in sample ids.
type Shard struct {
	Name    string `json:"name"`
	Path    string `json:"path"`
	SHA256  string `json:"sha256"`
	Bytes   int64  `json:"bytes"`
	Records int64  `json:"records"`
	Index   int    `json:"-"`
}

// Source is one corpus of the mixture.
type Source struct {
	Name   string  `json:"name"`
	Shards []Shard `json:"shards"`
	Index  int     `json:"-"`
}

// Tokenizer mirrors the manifest's tokenizer section.
type Tokenizer struct {
	Format      string `json:"format"`
	Normalizer  string `json:"normalizer"`
	Vocab       string `json:"vocab"`
	VocabSHA256 string `json:"vocab_sha256"`
	VocabSize   int    `json:"vocab_size"`
}

// Manifest is a parsed dataset.json.
type Manifest struct {
	Format    string    `json:"format"`
	Tokenizer Tokenizer `json:"tokenizer"`
	Sources   []Source  `json:"sources"`
	Root      string    `json:"-"`
	SHA256    string    `json:"-"`
}

// Error is reported to operators as INVALID_MANIFEST.
type Error struct{ Reason string }

func (e *Error) Error() string { return "INVALID_MANIFEST: " + e.Reason }

func invalid(format string, args ...any) error { return &Error{Reason: fmt.Sprintf(format, args...)} }

// Load parses root/dataset.json and checks its structure (not file contents).
func Load(root string) (*Manifest, error) {
	raw, err := os.ReadFile(filepath.Join(root, "dataset.json"))
	if err != nil {
		return nil, invalid("cannot read dataset.json: %v", err)
	}
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, invalid("dataset.json is not valid JSON: %v", err)
	}
	digest := sha256.Sum256(raw)
	m.SHA256 = hex.EncodeToString(digest[:])
	m.Root = root
	if m.Format != "wren-corpus-v1" {
		return nil, invalid("format %q is not wren-corpus-v1", m.Format)
	}
	if m.Tokenizer.Vocab == "" || m.Tokenizer.VocabSize != 4096 {
		return nil, invalid("tokenizer section incomplete")
	}
	if _, err := m.resolve(m.Tokenizer.Vocab); err != nil {
		return nil, err
	}
	if len(m.Sources) == 0 || len(m.Sources) > 255 {
		return nil, invalid("source count %d out of range", len(m.Sources))
	}
	sourceNames := map[string]bool{}
	for _, source := range m.Sources {
		if !namePattern.MatchString(source.Name) || sourceNames[source.Name] {
			return nil, invalid("invalid or duplicate source name %q", source.Name)
		}
		sourceNames[source.Name] = true
		if len(source.Shards) == 0 {
			return nil, invalid("source %s has no shards", source.Name)
		}
		shardNames := map[string]bool{}
		for _, shard := range source.Shards {
			if !namePattern.MatchString(shard.Name) || shardNames[shard.Name] {
				return nil, invalid("invalid or duplicate shard name %q in %s", shard.Name, source.Name)
			}
			shardNames[shard.Name] = true
			if _, err := m.resolve(shard.Path); err != nil {
				return nil, err
			}
		}
	}
	// Keep assignment order stable when manifests are regenerated: the exporter
	// does not guarantee any listing order, so sort sources and shards by name.
	sort.Slice(m.Sources, func(i, j int) bool { return m.Sources[i].Name < m.Sources[j].Name })
	for i := range m.Sources {
		shards := m.Sources[i].Shards
		sort.Slice(shards, func(a, b int) bool { return shards[a].Name < shards[b].Name })
		m.Sources[i].Index = i
		for h := range shards {
			shards[h].Index = h
		}
	}
	return &m, nil
}

func (m *Manifest) resolve(relative string) (string, error) {
	if relative == "" || filepath.IsAbs(relative) {
		return "", invalid("path %q must be relative", relative)
	}
	clean := filepath.Clean(filepath.Join(m.Root, relative))
	rootClean := filepath.Clean(m.Root)
	if clean != rootClean && !strings.HasPrefix(clean, rootClean+string(filepath.Separator)) {
		return "", invalid("path %q leaves the dataset root", relative)
	}
	return clean, nil
}

// ShardPath returns the absolute path of a shard file.
func (m *Manifest) ShardPath(shard Shard) string {
	path, _ := m.resolve(shard.Path)
	return path
}

// VerifyFiles checks every shard's size, SHA-256 and declared record count.
func (m *Manifest) VerifyFiles() error {
	for _, source := range m.Sources {
		for _, shard := range source.Shards {
			path := m.ShardPath(shard)
			file, err := os.Open(path)
			if err != nil {
				return invalid("shard %s: %v", shard.Name, err)
			}
			hasher := sha256.New()
			size, err := io.Copy(hasher, file)
			if err == nil {
				_, err = file.Seek(0, io.SeekStart)
			}
			header := make([]byte, 16)
			if err == nil {
				_, err = io.ReadFull(file, header)
			}
			file.Close()
			if err != nil {
				return invalid("shard %s: %v", shard.Name, err)
			}
			if size != shard.Bytes || hex.EncodeToString(hasher.Sum(nil)) != shard.SHA256 {
				return invalid("shard %s size or sha256 differs from manifest", shard.Name)
			}
			if string(header[:4]) != "WRS1" || binary.LittleEndian.Uint32(header[4:8]) != 1 {
				return invalid("shard %s is not wren-shard-v1", shard.Name)
			}
			if int64(binary.LittleEndian.Uint64(header[8:16])) != shard.Records {
				return invalid("shard %s record count differs from manifest", shard.Name)
			}
		}
	}
	return nil
}

// SourceIndex finds a source by name.
func (m *Manifest) SourceIndex(name string) (int, bool) {
	for i, source := range m.Sources {
		if source.Name == name {
			return i, true
		}
	}
	return 0, false
}

// TotalShards counts all shards.
func (m *Manifest) TotalShards() int {
	total := 0
	for _, source := range m.Sources {
		total += len(source.Shards)
	}
	return total
}
