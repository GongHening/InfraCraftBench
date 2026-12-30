// Package vocab reads a simtok merges file (docs/tokenizer.md section 2) and builds the vocabulary of the device
// core from it: the bytes of every ordinary token, derived exactly as simtok derives them (byte tokens first, then one
// token per merge, the bytes of its two parts concatenated).
//
// The file is the definition of the vocabulary. The device cares about the bytes table only (the core's vocabulary
// fingerprint covers it), not about the merge order, so any file that the card allows gives a device; the simtok v0
// file has 32768 entries. Smaller vocabularies of the same layout (16 special tokens, 256 byte tokens, merges) are
// accepted for tests. Anything the card forbids is refused: a merge that uses a token that does not exist yet, a pair
// that occurs twice, a number with a sign or a leading zero, a missing final newline.
package vocab

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"

	"infracraftbench/simaccel/daemon/internal/sac"
)

const (
	// NSpecial and EOS are fixed by the card: ids 0 to 15 are special, the EOS token is 2.
	NSpecial = 16
	EOS      = 2

	maxFile     = 1 << 20 // libsimtok refuses a longer file too; a v0 file is 390 KB at most
	maxTokenLen = 1024    // ditto: a merge that would make a longer token is refused
	maxVocab    = 65536   // the core's limit
	minVocab    = NSpecial + 256
)

// Table is the parsed vocabulary: ordinary token i (id NSpecial + i) has the bytes Data[Offsets[i]:Offsets[i+1]].
type Table struct {
	NTokens uint32
	Offsets []uint32
	Data    []byte
	Merges  int
	// SHA256 of the file, hex.
	SHA256 string
}

// Parse parses the text of a merges file.
func Parse(file []byte) (*Table, error) {
	if len(file) > maxFile {
		return nil, fmt.Errorf("merges file longer than %d bytes", maxFile)
	}
	if len(file) == 0 || file[len(file)-1] != '\n' {
		return nil, fmt.Errorf("merges file must end with a newline")
	}
	lines := bytes.Split(file[:len(file)-1], []byte{'\n'})
	if len(lines) < 3 {
		return nil, fmt.Errorf("merges file has fewer than 3 lines")
	}
	if string(lines[0]) != "#simtok v0" {
		return nil, fmt.Errorf("line 1 is not %q", "#simtok v0")
	}
	vs, err := headerInt(lines[1], "vocab_size ", 2)
	if err != nil {
		return nil, err
	}
	ns, err := headerInt(lines[2], "n_special ", 3)
	if err != nil {
		return nil, err
	}
	if ns != NSpecial {
		return nil, fmt.Errorf("n_special is %d, the card fixes it at %d", ns, NSpecial)
	}
	if vs < minVocab || vs > maxVocab {
		return nil, fmt.Errorf("vocab_size %d outside [%d, %d]", vs, minVocab, maxVocab)
	}
	nm := vs - minVocab
	if len(lines)-3 != nm {
		return nil, fmt.Errorf("merges file has %d merge lines, vocab_size %d needs %d", len(lines)-3, vs, nm)
	}
	// token i of the table is the id NSpecial + i; 0 .. 255 are the byte tokens
	nOrd := vs - NSpecial
	offsets := make([]uint32, nOrd+1)
	data := make([]byte, 0, nOrd*6)
	for b := 0; b < 256; b++ {
		offsets[b] = uint32(len(data))
		data = append(data, byte(b))
	}
	offsets[256] = uint32(len(data))
	seen := make(map[uint64]int, nm)
	for r := 0; r < nm; r++ {
		ln := lines[3+r]
		l, rr, err := mergeLine(ln, 4+r, NSpecial+256+r)
		if err != nil {
			return nil, err
		}
		key := uint64(l)<<32 | uint64(rr)
		if first, dup := seen[key]; dup {
			return nil, fmt.Errorf("line %d: the pair also occurs on line %d", 4+r, first)
		}
		seen[key] = 4 + r
		llo, lhi := offsets[l-NSpecial], offsets[l-NSpecial+1]
		rlo, rhi := offsets[rr-NSpecial], offsets[rr-NSpecial+1]
		if int(lhi-llo)+int(rhi-rlo) > maxTokenLen {
			return nil, fmt.Errorf("line %d: the token would be longer than %d bytes", 4+r, maxTokenLen)
		}
		data = append(data, data[llo:lhi]...) // both parts lie before the end of data, whichever way append moves it
		data = append(data, data[rlo:rhi]...)
		offsets[257+r] = uint32(len(data))
	}
	sum := sha256.Sum256(file)
	return &Table{NTokens: uint32(vs), Offsets: offsets, Data: data, Merges: nm, SHA256: hex.EncodeToString(sum[:])}, nil
}

func headerInt(line []byte, prefix string, lineNo int) (int, error) {
	if !bytes.HasPrefix(line, []byte(prefix)) {
		return 0, fmt.Errorf("line %d is not %q followed by a number", lineNo, prefix)
	}
	v, err := canonicalInt(line[len(prefix):])
	if err != nil {
		return 0, fmt.Errorf("line %d: %v", lineNo, err)
	}
	return v, nil
}

func canonicalInt(b []byte) (int, error) {
	if len(b) == 0 || len(b) > 5 {
		return 0, fmt.Errorf("a decimal number of 1 to 5 digits is expected")
	}
	for i, c := range b {
		if c < '0' || c > '9' || (c == '0' && i == 0 && len(b) > 1) {
			return 0, fmt.Errorf("%q is not a canonical decimal number", b)
		}
	}
	v, _ := strconv.Atoi(string(b))
	return v, nil
}

func mergeLine(ln []byte, lineNo, limit int) (int, int, error) {
	sp := bytes.IndexByte(ln, ' ')
	if sp < 0 {
		return 0, 0, fmt.Errorf("line %d: two numbers separated by one space are expected", lineNo)
	}
	l, err := canonicalInt(ln[:sp])
	if err != nil {
		return 0, 0, fmt.Errorf("line %d: %v", lineNo, err)
	}
	r, err := canonicalInt(ln[sp+1:])
	if err != nil {
		return 0, 0, fmt.Errorf("line %d: %v", lineNo, err)
	}
	if l < NSpecial || l >= limit || r < NSpecial || r >= limit {
		return 0, 0, fmt.Errorf("line %d: a part must be a byte token or an earlier merge (16 <= id < %d)", lineNo, limit)
	}
	return l, r, nil
}

// Load reads and parses a merges file.
func Load(path string) (*Table, error) {
	f, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	t, err := Parse(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return t, nil
}

// Build creates the core vocabulary of the table.
func (t *Table) Build() (*sac.Vocab, error) {
	v, err := sac.NewVocab(t.NTokens, NSpecial, EOS, t.Offsets, t.Data)
	if err != nil {
		return nil, fmt.Errorf("vocabulary refused by the core: %v", err)
	}
	return v, nil
}

// TokenBytes returns the bytes of an ordinary token id (nil for a special token or an id out of range).
func (t *Table) TokenBytes(id uint32) []byte {
	if id < NSpecial || id >= t.NTokens {
		return nil
	}
	i := id - NSpecial
	return t.Data[t.Offsets[i]:t.Offsets[i+1]]
}
