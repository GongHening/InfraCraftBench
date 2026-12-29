// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Package manifest holds the release manifest types shared by the origin and the
// controller. Only the v1 (whole-file digest) format exists today.
package manifest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
)

var (
	modelPattern   = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	versionPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)
	filePattern    = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}$`)
	digestPattern  = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// ErrInvalid marks a manifest that does not follow the card.
var ErrInvalid = errors.New("invalid manifest")

func ValidModel(s string) bool   { return modelPattern.MatchString(s) }
func ValidVersion(s string) bool { return versionPattern.MatchString(s) }
func ValidDigest(s string) bool  { return digestPattern.MatchString(s) }

func ValidFileName(s string) bool {
	return filePattern.MatchString(s) && s != "MANIFEST.json"
}

// FileEntry describes one file of a release.
type FileEntry struct {
	Bytes  int64  `json:"bytes"`
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
}

// V1 is the legacy manifest. It identifies files by name and whole-file digest.
type V1 struct {
	Files      []FileEntry `json:"files"`
	Model      string      `json:"model"`
	TotalBytes int64       `json:"total_bytes"`
	Version    string      `json:"version"`
}

// SortFiles orders files by the bytewise order of their names.
func (m *V1) SortFiles() {
	sort.Slice(m.Files, func(i, j int) bool { return m.Files[i].Name < m.Files[j].Name })
}

// Canonical returns the canonical encoding: sorted keys, no white space.
func (m V1) Canonical() []byte {
	var b bytes.Buffer
	b.WriteString(`{"files":[`)
	for i, f := range m.Files {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`{"bytes":`)
		b.WriteString(strconv.FormatInt(f.Bytes, 10))
		b.WriteString(`,"name":`)
		b.WriteString(QuoteString(f.Name))
		b.WriteString(`,"sha256":`)
		b.WriteString(QuoteString(f.SHA256))
		b.WriteByte('}')
	}
	b.WriteString(`],"model":`)
	b.WriteString(QuoteString(m.Model))
	b.WriteString(`,"total_bytes":`)
	b.WriteString(strconv.FormatInt(m.TotalBytes, 10))
	b.WriteString(`,"version":`)
	b.WriteString(QuoteString(m.Version))
	b.WriteByte('}')
	return b.Bytes()
}

// QuoteString escapes like the manifest card: only quote, backslash and control
// characters; other code points are written as UTF-8.
func QuoteString(s string) string {
	var b bytes.Buffer
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		default:
			if r < 0x20 {
				fmt.Fprintf(&b, `\u%04x`, r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}

// ParseV1 decodes and validates a v1 manifest. It does not require canonical
// bytes; callers that compare manifests compare Canonical() output.
func ParseV1(data []byte) (V1, error) {
	var m V1
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return V1{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if !ValidModel(m.Model) || !ValidVersion(m.Version) {
		return V1{}, fmt.Errorf("%w: bad model or version", ErrInvalid)
	}
	var total int64
	seen := map[string]bool{}
	for _, f := range m.Files {
		if !ValidFileName(f.Name) || seen[f.Name] || f.Bytes < 0 || !ValidDigest(f.SHA256) {
			return V1{}, fmt.Errorf("%w: bad file entry %q", ErrInvalid, f.Name)
		}
		seen[f.Name] = true
		total += f.Bytes
	}
	if total != m.TotalBytes {
		return V1{}, fmt.Errorf("%w: total_bytes %d != %d", ErrInvalid, m.TotalBytes, total)
	}
	return m, nil
}
