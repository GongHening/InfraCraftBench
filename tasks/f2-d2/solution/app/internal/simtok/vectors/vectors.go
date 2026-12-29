// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package vectors reads what the tests of packages simtok and textstream take from the task package: the test vectors
// (interfaces/vectors/*.jsonl) and the merges file. It is used by tests only; the server does not import it.
//
// Set F2_TASK for a standalone copy. In a checkout, use the task beside solution/.
package vectors

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// TaskDir returns the directory of the rendered task package (the one that holds interfaces/).
func TaskDir() (string, error) {
	if d := os.Getenv("F2_TASK"); d != "" {
		return d, nil
	}
	wd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for dir := wd; ; dir = filepath.Dir(dir) {
		cand := filepath.Join(dir, "environment", "task")
		if st, err := os.Stat(filepath.Join(cand, "interfaces")); err == nil && st.IsDir() {
			return cand, nil
		}
		if filepath.Dir(dir) == dir {
			return "", fmt.Errorf("vectors: set F2_TASK to the task directory (no environment/task above %s)", wd)
		}
	}
}

// Path returns the path of a file below interfaces/ of the task package.
func Path(rel string) (string, error) {
	dir, err := TaskDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "interfaces", rel), nil
}

// Header is the first line of a vectors file.
type Header struct {
	Format           string `json:"format"`
	Version          int    `json:"version"`
	MergesSHA256     string `json:"merges_sha256"`
	VocabFingerprint string `json:"vocab_fingerprint"`
	CoreSemantics    string `json:"core_semantics"`
	CoreFingerprint  string `json:"core_fingerprint"`
	Count            int    `json:"count"`
}

// Each calls fn with the raw JSON of every case of the given kind in a vectors file (relative to interfaces/vectors/), in file order,
// and returns the header. It stops at the first error of fn.
func Each(file, kind string, fn func(id string, raw []byte) error) (Header, error) {
	path, err := Path(filepath.Join("vectors", file))
	if err != nil {
		return Header{}, err
	}
	f, err := os.Open(path)
	if err != nil {
		return Header{}, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	var hdr Header
	first := true
	for sc.Scan() {
		line := sc.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		if first {
			first = false
			if err := json.Unmarshal(line, &hdr); err != nil {
				return hdr, fmt.Errorf("%s: header: %w", path, err)
			}
			continue
		}
		var probe struct {
			ID   string `json:"id"`
			Kind string `json:"kind"`
		}
		if err := json.Unmarshal(line, &probe); err != nil {
			return hdr, fmt.Errorf("%s: %w", path, err)
		}
		if probe.Kind != kind {
			continue
		}
		if err := fn(probe.ID, line); err != nil {
			return hdr, fmt.Errorf("%s: %s: %w", path, probe.ID, err)
		}
	}
	return hdr, sc.Err()
}

// TokenBytes builds the byte table of the vocabulary from a merges file (tokenizer.md Sections 1 and 2) without libsimtok: the
// special tokens 0..15 have no bytes (nil), token 16+b is the byte b, and merge number r creates token 272+r from the bytes of its
// two parts. It is the independent source that the tests compare libsimtok's table with.
func TokenBytes(mergesPath string) ([][]byte, error) {
	raw, err := os.ReadFile(mergesPath)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(raw), "\n")
	if len(lines) < 4 || lines[0] != "#simtok v0" || lines[1] != "vocab_size 32768" || lines[2] != "n_special 16" {
		return nil, fmt.Errorf("%s: not a simtok v0 merges file", mergesPath)
	}
	tb := make([][]byte, 32768)
	for b := 0; b < 256; b++ {
		tb[16+b] = []byte{byte(b)}
	}
	r := 0
	for _, ln := range lines[3:] {
		if ln == "" {
			continue
		}
		f := strings.Fields(ln)
		if len(f) != 2 {
			return nil, fmt.Errorf("%s: bad merge line %q", mergesPath, ln)
		}
		l, err1 := strconv.Atoi(f[0])
		rr, err2 := strconv.Atoi(f[1])
		if err1 != nil || err2 != nil || l < 16 || rr < 16 || l >= 272+r || rr >= 272+r {
			return nil, fmt.Errorf("%s: bad merge line %q", mergesPath, ln)
		}
		joined := make([]byte, 0, len(tb[l])+len(tb[rr]))
		joined = append(joined, tb[l]...)
		joined = append(joined, tb[rr]...)
		tb[272+r] = joined
		r++
	}
	if r != 32496 {
		return nil, fmt.Errorf("%s: %d merges, want 32496", mergesPath, r)
	}
	return tb, nil
}
