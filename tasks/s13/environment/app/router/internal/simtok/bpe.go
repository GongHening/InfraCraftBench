// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package simtok is the router's pure-Go port of the simtok v0 tokenizer (interfaces/tokenizer.md).
// The router needs token ids to compute affinity hashes without a round trip to an engine, and the
// router binary is built with CGO disabled, so it cannot link libsimtok.
package simtok

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
)

// Special token ids fixed by the simtok v0 format.
const (
	BOS       uint32 = 1
	EOS       uint32 = 2
	System    uint32 = 4
	User      uint32 = 5
	Assistant uint32 = 6
	End       uint32 = 7

	byteBase   = 16
	firstMerge = 272
	vocabSize  = 32768
	maxPiece   = 64
	cacheLimit = 200000
)

type pair struct{ l, r uint32 }

// Tokenizer is immutable after Load except for its encode cache.
type Tokenizer struct {
	ranks map[pair]uint32
	table [][]byte
	mu    sync.Mutex
	cache map[string][]uint32
}

// Load reads a simtok v0 merges file.
func Load(path string) (*Tokenizer, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 64*1024)
	for i, want := range []string{"#simtok v0", "vocab_size 32768", "n_special 16"} {
		if !sc.Scan() {
			return nil, fmt.Errorf("merges: missing header line %d", i+1)
		}
		if sc.Text() != want {
			return nil, fmt.Errorf("merges: header line %d is %q", i+1, sc.Text())
		}
	}
	t := &Tokenizer{
		ranks: make(map[pair]uint32, vocabSize),
		table: make([][]byte, firstMerge, vocabSize),
		cache: make(map[string][]uint32),
	}
	for b := 0; b < 256; b++ {
		t.table[byteBase+b] = []byte{byte(b)}
	}
	for sc.Scan() {
		left, right, ok := strings.Cut(sc.Text(), " ")
		if !ok {
			return nil, errors.New("merges: malformed merge line")
		}
		l, errL := strconv.ParseUint(left, 10, 32)
		r, errR := strconv.ParseUint(right, 10, 32)
		id := uint32(len(t.table))
		if errL != nil || errR != nil || l < byteBase || r < byteBase || uint32(l) >= id || uint32(r) >= id {
			return nil, fmt.Errorf("merges: bad merge creating token %d", id)
		}
		p := pair{uint32(l), uint32(r)}
		if _, dup := t.ranks[p]; dup {
			return nil, fmt.Errorf("merges: duplicate pair creating token %d", id)
		}
		t.ranks[p] = id - firstMerge
		joined := make([]byte, 0, len(t.table[l])+len(t.table[r]))
		joined = append(joined, t.table[l]...)
		joined = append(joined, t.table[r]...)
		t.table = append(t.table, joined)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(t.table) != vocabSize {
		return nil, fmt.Errorf("merges: %d tokens, want %d", len(t.table), vocabSize)
	}
	return t, nil
}

func class(b byte) byte {
	switch {
	case (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z'):
		return 'A'
	case b >= '0' && b <= '9':
		return 'D'
	case b >= 0x80:
		return 'U'
	case b <= 0x20 || b == 0x7f:
		return 'W'
	default:
		return 'P'
	}
}

// Pretokenize cuts text into pre-tokens (tokenizer.md Section 3).
func Pretokenize(text []byte) [][]byte {
	var out [][]byte
	n := len(text)
	for i := 0; i < n; {
		start, run := i, i
		if text[i] == ' ' && i+1 < n && class(text[i+1]) != 'W' {
			run = i + 1
		}
		var end int
		if c := class(text[run]); c != 'W' {
			end = run + 1
			for end < n && class(text[end]) == c && !(c == 'D' && end-run >= 3) {
				end++
			}
		} else {
			end = i
			for end < n && class(text[end]) == 'W' {
				end++
			}
			if end < n && end-i > 1 && text[end-1] == ' ' {
				end--
			}
		}
		for p := start; p < end; p += maxPiece {
			q := p + maxPiece
			if q > end {
				q = end
			}
			out = append(out, text[p:q])
		}
		i = end
	}
	return out
}

func (t *Tokenizer) bpe(piece []byte) []uint32 {
	ids := make([]uint32, len(piece))
	for i, b := range piece {
		ids[i] = byteBase + uint32(b)
	}
	for len(ids) > 1 {
		var best uint32
		found := false
		for i := 0; i+1 < len(ids); i++ {
			if r, ok := t.ranks[pair{ids[i], ids[i+1]}]; ok && (!found || r < best) {
				best, found = r, true
			}
		}
		if !found {
			break
		}
		merged := make([]uint32, 0, len(ids))
		for i := 0; i < len(ids); {
			if i+1 < len(ids) {
				if r, ok := t.ranks[pair{ids[i], ids[i+1]}]; ok && r == best {
					merged = append(merged, firstMerge+best)
					i += 2
					continue
				}
			}
			merged = append(merged, ids[i])
			i++
		}
		ids = merged
	}
	return ids
}

// Encode tokenizes text bytes; special tokens are never produced.
func (t *Tokenizer) Encode(text []byte) []uint32 {
	var out []uint32
	for _, piece := range Pretokenize(text) {
		key := string(piece)
		t.mu.Lock()
		ids, ok := t.cache[key]
		t.mu.Unlock()
		if !ok {
			ids = t.bpe(piece)
			t.mu.Lock()
			if len(t.cache) < cacheLimit {
				t.cache[key] = ids
			}
			t.mu.Unlock()
		}
		out = append(out, ids...)
	}
	return out
}

// TokenBytes returns the bytes of a token id; special tokens have none.
func (t *Tokenizer) TokenBytes(id uint32) []byte {
	if int(id) >= len(t.table) {
		return nil
	}
	return t.table[id]
}
