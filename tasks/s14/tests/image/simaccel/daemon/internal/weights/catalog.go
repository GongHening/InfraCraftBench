package weights

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"infracraftbench/simaccel/daemon/internal/sac"
)

// The manifests of the releases that a device may load from a weights directory of the node's data volume (interface 0.2,
// docs/simaccel.md Section 3.8) are given to the daemon by the grader (--weights-manifest). The file has one manifest per
// line (JSON Lines), each in the canonical form of the task's object store: UTF-8 JSON with the keys in lexicographic order
// and no whitespace,
//
//	{"base":null,"files":[{"bytes":N,"name":"weights-0000.bin","sha256":"<64 hex digits>"}],"kind":"model","release":"sim-3b-v1","total_bytes":N}
//	{"base":"sim-7b-v1","files":[...],"kind":"adapter","release":"lora-alpha-v1","total_bytes":N}
//
// The MANIFEST.json of a weights directory must be those bytes (without the line end), and every file that it lists must
// have the listed size and SHA-256. The daemon refuses a file with a line that is not in the canonical form: a manifest that
// the device compares byte for byte must be written the way the object store writes it.

// Release kinds of a manifest.
const (
	KindModel   = "model"
	KindAdapter = "adapter"
)

// Release is one manifest of the catalog.
type Release struct {
	Kind    string // KindModel or KindAdapter
	Release string // "sim-7b-v1", "lora-alpha-v1"
	Base    string // adapters: the release of the base model
	Files   []File
	Total   uint64
	Raw     []byte // the canonical bytes of the manifest, without a line end
}

// relFile and manifestJSON have their fields in the order of the keys of the canonical form.
type relFile struct {
	Bytes  uint64 `json:"bytes"`
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
}

type manifestJSON struct {
	Base       *string   `json:"base"`
	Files      []relFile `json:"files"`
	Kind       string    `json:"kind"`
	Release    string    `json:"release"`
	TotalBytes uint64    `json:"total_bytes"`
}

func (m *manifestJSON) canonical() ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(m); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

// CanonicalManifest returns the manifest bytes of a release in the canonical form (the form the object store serves).
// base is the release of the base model for an adapter and "" for a model.
func CanonicalManifest(kind, release, base string, files []File) ([]byte, error) {
	m := manifestJSON{Kind: kind, Release: release}
	if kind == KindAdapter {
		m.Base = &base
	}
	for _, f := range files {
		m.Files = append(m.Files, relFile{Bytes: f.Bytes, Name: f.Name, SHA256: f.SHA256})
		m.TotalBytes += f.Bytes
	}
	return m.canonical()
}

// maxManifest is the largest manifest accepted, in bytes.
const maxManifest = 1 << 20

// ParseRelease parses one manifest line of the catalog. It accepts the canonical form only.
func ParseRelease(raw []byte) (*Release, error) {
	if len(raw) > maxManifest {
		return nil, errors.New("manifest longer than 1 MiB")
	}
	var m manifestJSON
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("manifest: %w", err)
	}
	if dec.More() {
		return nil, errors.New("manifest: trailing text")
	}
	r := &Release{Kind: m.Kind, Release: m.Release, Raw: append([]byte(nil), raw...)}
	switch m.Kind {
	case KindModel:
		if m.Base != nil {
			return nil, errors.New("manifest: a model has no base")
		}
	case KindAdapter:
		if m.Base == nil || !validRelease(*m.Base) {
			return nil, errors.New("manifest: an adapter needs the release of its base model")
		}
		r.Base = *m.Base
	default:
		return nil, fmt.Errorf("manifest: kind %q", m.Kind)
	}
	if !validRelease(m.Release) {
		return nil, fmt.Errorf("manifest: release %q is not <name>-<version>", m.Release)
	}
	if len(m.Files) == 0 || len(m.Files) > 4096 {
		return nil, errors.New("manifest: between 1 and 4096 files")
	}
	seen := map[string]bool{}
	var total uint64
	for _, f := range m.Files {
		if !goodFileName(f.Name) || f.Name == ManifestName || seen[f.Name] {
			return nil, errors.New("manifest: bad file name")
		}
		seen[f.Name] = true
		if !isLowerHex64(f.SHA256) {
			return nil, errors.New("manifest: sha256 is 64 lower-case hexadecimal digits")
		}
		total += f.Bytes
		r.Files = append(r.Files, File{Name: f.Name, Bytes: f.Bytes, SHA256: f.SHA256})
	}
	if total != m.TotalBytes {
		return nil, errors.New("manifest: total_bytes is not the sum of the files")
	}
	r.Total = total
	canon, err := m.canonical()
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(canon, raw) {
		return nil, errors.New("manifest is not in the canonical form (keys in lexicographic order, no whitespace)")
	}
	return r, nil
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil && s == strings.ToLower(s)
}

// SplitRelease returns the name and the version of "lora-alpha-v1": the text after the last hyphen is the version.
func SplitRelease(release string) (name, version string, ok bool) {
	if !validRelease(release) {
		return "", "", false
	}
	i := strings.LastIndexByte(release, '-')
	return release[:i], release[i+1:], true
}

// Catalog is the table of the releases the device was given manifests for.
type Catalog struct {
	dynamicPath string // X1: evaluator-owned append-only canonical catalog

	rel   map[string]*Release // kind + " " + release
	order []*Release
}

// NewCatalog makes an empty catalog.
func NewCatalog() *Catalog { return &Catalog{rel: map[string]*Release{}} }

// Add enters a release; a second manifest of the same kind and release is an error.
func (c *Catalog) Add(r *Release) error {
	k := r.Kind + " " + r.Release
	if _, dup := c.rel[k]; dup {
		return fmt.Errorf("two manifests for the %s %s", r.Kind, r.Release)
	}
	c.rel[k] = r
	c.order = append(c.order, r)
	return nil
}

// LoadCatalog reads a --weights-manifest file.
func LoadCatalog(path string) (*Catalog, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c := NewCatalog()
	for n, line := range bytes.Split(raw, []byte("\n")) {
		line = bytes.TrimSuffix(line, []byte("\r"))
		if len(line) == 0 {
			continue
		}
		r, err := ParseRelease(line)
		if err != nil {
			return nil, fmt.Errorf("%s:%d: %w", path, n+1, err)
		}
		if err := c.Add(r); err != nil {
			return nil, fmt.Errorf("%s:%d: %w", path, n+1, err)
		}
	}
	if os.Getenv("SIMACCEL_X1_DYNAMIC_CATALOG") == "1" {
		absolute, err := filepath.Abs(path)
		if err != nil { return nil, err }
		c.dynamicPath = absolute
	}
	return c, nil
}

// Get returns the release of this kind, or nil.
func (c *Catalog) Get(kind, release string) *Release {
	if c == nil {
		return nil
	}
	if c.dynamicPath != "" {
        current, err := LoadCatalog(c.dynamicPath)
        if err != nil { return nil }
        for key, old := range c.rel {
            next := current.rel[key]
            if next == nil || !bytes.Equal(old.Raw, next.Raw) { return nil }
        }
        return current.rel[kind+" "+release]
    }
    return c.rel[kind+" "+release]
}

// Lookup returns the release of this kind that the device knows as the pair (name, version), or nil. A release is that one
// pair: SplitRelease cuts "lora-alpha-v1" at its last hyphen into ("lora-alpha", "v1"), and the calls that name a model or
// adapter by two names are served only when they name exactly that pair. ("lora", "alpha-v1") makes the same text and is not
// the release, no more than ("lora-alpha", "v1-rc") is the release "lora-alpha-v1-rc" (whose pair is ("lora-alpha-v1", "rc")).
// A device that answered to every pair of names with the right text would load things it does not list.
func (c *Catalog) Lookup(kind, name, version string) *Release {
	if n, v, ok := SplitRelease(name + "-" + version); !ok || n != name || v != version {
		return nil
	}
	return c.Get(kind, name+"-"+version)
}

// Releases lists the releases of a kind in the order of the file.
func (c *Catalog) Releases(kind string) []*Release {
	if c == nil {
		return nil
	}
	var out []*Release
	for _, r := range c.order {
		if r.Kind == kind {
			out = append(out, r)
		}
	}
	return out
}

// Len is the number of manifests.
func (c *Catalog) Len() int {
	if c == nil {
		return 0
	}
	return len(c.order)
}

// FileScale is how much smaller the weight files are than the weights they stand for: the files of a release are 1/FileScale of
// its real size (docs/simaccel.md Section 2: "the weight files on disk are 1:8 scaled"; simaccel-mkstore --scale), and the
// bandwidth at which they are read is divided by the same factor, so that a load takes the modelled time.
const FileScale = 8

// ModelSizes is what CheckAgainstDevice needs of the device model table; dev.ModelTable has it. Spec is sac.OK for a model
// of the table and gives its weights size (sac.ModelSpec.WeightsBytes).
type ModelSizes interface {
	Spec(modelID, version string) (sac.ModelSpec, int32)
}

// CheckAgainstDevice checks every manifest of the catalog against the device it is meant for and returns what is wrong, one
// error for each fault (none: the catalog fits). The files of a release are 1/scale of the real weights, so total_bytes is
// ceil(real size / scale):
//
//   - a model must be in the device model table, under the name and version that its release is cut into at the last
//     hyphen, and its total_bytes must be the scaled size of the weights the table gives for it (sim-7b: 13.5 GiB, of which
//     1/8 are 1,811,939,328 bytes);
//   - an adapter's total_bytes must be the scaled size of an adapter's weights, adapterBytes (128 MiB, 1/8 of it 16 MiB), and
//     the release of its base model must be in the table.
//
// A manifest whose sizes are not these makes loads from the weights directories of the grader take less or more time than the
// device models, without any call failing; the daemon cannot see that when it loads. models.Spec is the device model table
// (--latency-params changes no weights size), scale is FileScale, adapterBytes is dev.AdapterWeightsBytes.
func (c *Catalog) CheckAgainstDevice(models ModelSizes, adapterBytes, scale uint64) []error {
	if c == nil {
		return nil
	}
	if scale == 0 {
		return []error{errors.New("the scale of the weight files is 0")}
	}
	scaled := func(real uint64) uint64 { return (real + scale - 1) / scale }
	var errs []error
	for _, r := range c.order {
		name, version, ok := SplitRelease(r.Release)
		if !ok {
			errs = append(errs, fmt.Errorf("%s %s: not a release <name>-<version>", r.Kind, r.Release))
			continue
		}
		switch r.Kind {
		case KindModel:
			spec, rc := models.Spec(name, version)
			if rc != sac.OK {
				errs = append(errs, fmt.Errorf("model %s: the device model table has no model %q in version %q (the release is cut at its last hyphen)", r.Release, name, version))
				continue
			}
			if want := scaled(spec.WeightsBytes); r.Total != want {
				errs = append(errs, fmt.Errorf("model %s: total_bytes is %d, but the files of a model of %d bytes of weights, 1/%d scaled, add up to %d", r.Release, r.Total, spec.WeightsBytes, scale, want))
			}
		case KindAdapter:
			if want := scaled(adapterBytes); r.Total != want {
				errs = append(errs, fmt.Errorf("adapter %s: total_bytes is %d, but the files of an adapter of %d bytes of weights, 1/%d scaled, add up to %d", r.Release, r.Total, adapterBytes, scale, want))
			}
			if bn, bv, ok := SplitRelease(r.Base); !ok {
				errs = append(errs, fmt.Errorf("adapter %s: its base %q is not a release <name>-<version>", r.Release, r.Base))
			} else if _, rc := models.Spec(bn, bv); rc != sac.OK {
				errs = append(errs, fmt.Errorf("adapter %s: its base model %s is not in the device model table", r.Release, r.Base))
			}
		}
	}
	return errs
}
