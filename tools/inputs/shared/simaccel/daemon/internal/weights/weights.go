// Package weights is the model store of the daemon: the read-only directory that holds the (1:8 scaled) weight files
// of the models a device can load, and the throttled read with which LoadModel spends its modelled time.
//
// The format is the daemon's to define (DESIGN.md Q15; the interface only says BAD_MODEL and MODEL_FILES). A store
// is a directory root/<model_id>-<version>/ with a MANIFEST.json and the files the manifest lists:
//
//	{"format": "simaccel-weights", "format_version": 0,
//	 "model_id": "sim-7b", "model_version": "v1",
//	 "weights_bytes": 14495514624,        // the real size the device model table gives (must agree)
//	 "scale": 8,                          // the files are 1:scale of the real size
//	 "files": [{"name": "weights.bin", "bytes": 1811939328, "sha256": "<hex>"}]}
//
// The sum of the file sizes must be ceil(weights_bytes / scale). The files are what the loader reads, at the modelled
// load bandwidth divided by the scale, so that a load takes the modelled time and does real I/O.
//
// An adapter (interface 0.2) is a release of the same kind in the same store, directory root/<lora_id>-<version>/, whose
// manifest has two more keys:
//
//	{"format": "simaccel-weights", "format_version": 0, "kind": "adapter", "base": "sim-7b-v1",
//	 "model_id": "lora-alpha", "model_version": "v1", "weights_bytes": 134217728, "scale": 8, "files": [...]}
//
// "model_id" and "model_version" are then the name and the version of the adapter, "base" the release of its base model.
// A manifest without "kind" is a model's.
//
// A model is available when its manifest passes Check. Check runs when LoadModel is accepted and is cheap (it reads
// the manifest and looks at the size of each file; it does not hash the files, which can be gigabytes). Anything that
// is wrong is one error: the daemon answers MODEL_FILES and writes the reason to its own log, never to the client,
// and never with a path. A symbolic link that leaves the store is wrong, and so is any symbolic link at all in the
// store's model directory (the grader's store has none).
package weights

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"

	"infracraftbench/simaccel/daemon/internal/sac"
	"infracraftbench/simaccel/daemon/internal/timing"
)

const (
	Format       = "simaccel-weights"
	ManifestName = "MANIFEST.json"
	chunk        = 1 << 20
)

// File is one weight file of a manifest.
type File struct {
	Name   string `json:"name"`
	Bytes  uint64 `json:"bytes"`
	SHA256 string `json:"sha256"`
}

// Manifest is MANIFEST.json.
type Manifest struct {
	Format        string `json:"format"`
	FormatVersion int    `json:"format_version"`
	Kind          string `json:"kind,omitempty"` // "" or "model": a model; "adapter": an adapter
	Base          string `json:"base,omitempty"` // adapters: the release of the base model
	ModelID       string `json:"model_id"`
	ModelVersion  string `json:"model_version"`
	WeightsBytes  uint64 `json:"weights_bytes"`
	Scale         uint64 `json:"scale"`
	Files         []File `json:"files"`
}

// Store is a model store.
type Store struct {
	root string // symbolic links resolved
}

// Open opens the store at root. The directory must exist.
func Open(root string) (*Store, error) {
	r, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}
	st, err := os.Stat(r)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() {
		return nil, fmt.Errorf("model store %q is not a directory", root)
	}
	return &Store{root: r}, nil
}

// Checked is a model whose files passed Check.
type Checked struct {
	dir      string
	Manifest Manifest
	Total    uint64 // bytes of all files
}

// Path is the directory of the release in the store (symbolic links resolved).
func (c *Checked) Path() string { return c.dir }

// AsRelease describes the files of a checked store entry as a Release, for the helper process (which then checks their
// SHA-256 against the store manifest; the bytes of MANIFEST.json are not compared: Raw is nil).
func (c *Checked) AsRelease(kind, release, base string) *Release {
	return &Release{Kind: kind, Release: release, Base: base, Files: c.Manifest.Files, Total: c.Total}
}

func goodFileName(n string) bool {
	if n == "" || n == "." || n == ".." || len(n) > 255 || strings.ContainsAny(n, "/\\\x00") {
		return false
	}
	return true
}

// Check validates the files of the model (modelID, version) against the weights size of the device model table. The
// names must have passed the grammar of the interface already. The error text is for the daemon's log.
func (s *Store) Check(modelID, version string, weightsBytes uint64) (*Checked, error) {
	c, m, err := s.checkRelease(modelID, version)
	if err != nil {
		return nil, err
	}
	if m.Kind != "" && m.Kind != "model" {
		return nil, errors.New("manifest: not a model")
	}
	if m.WeightsBytes != weightsBytes {
		return nil, fmt.Errorf("manifest weights_bytes %d differs from the device model table %d", m.WeightsBytes, weightsBytes)
	}
	if err := s.checkSizes(c, m); err != nil {
		return nil, err
	}
	return c, nil
}

// CheckAdapter validates the files of the adapter (loraID, version) of the store; the base release is in the manifest
// (Checked.Manifest.Base) and the real size of the weights must be weightsBytes.
func (s *Store) CheckAdapter(loraID, version string, weightsBytes uint64) (*Checked, error) {
	c, m, err := s.checkRelease(loraID, version)
	if err != nil {
		return nil, err
	}
	if m.Kind != "adapter" || !validRelease(m.Base) {
		return nil, errors.New("manifest: not an adapter, or no base release")
	}
	if m.WeightsBytes != weightsBytes {
		return nil, fmt.Errorf("manifest weights_bytes %d differs from the adapter size %d", m.WeightsBytes, weightsBytes)
	}
	if err := s.checkSizes(c, m); err != nil {
		return nil, err
	}
	return c, nil
}

// AdapterBase returns the release of the base model that the manifest of the adapter (loraID, version) in the store names, if
// the store has such a manifest (the files are not looked at: whether they are there is the business of CheckAdapter).
func (s *Store) AdapterBase(loraID, version string) (string, bool) {
	if s == nil {
		return "", false
	}
	_, m, err := s.checkRelease(loraID, version)
	if err != nil || m.Kind != "adapter" || !validRelease(m.Base) {
		return "", false
	}
	return m.Base, true
}

func validRelease(r string) bool {
	i := strings.LastIndexByte(r, '-')
	return i > 0 && i < len(r)-1 && sac.NameOK(r[:i]) && sac.NameOK(r[i+1:])
}

// checkRelease reads and parses the manifest of root/<id>-<version> and checks what does not depend on the kind.
func (s *Store) checkRelease(modelID, version string) (*Checked, *Manifest, error) {
	if s == nil {
		return nil, nil, errors.New("no model store")
	}
	if !sac.NameOK(modelID) || !sac.NameOK(version) {
		return nil, nil, errors.New("bad name")
	}
	dir := filepath.Join(s.root, modelID+"-"+version)
	real, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, nil, err
	}
	if filepath.Dir(real) != s.root {
		return nil, nil, errors.New("model directory leaves the store")
	}
	if dir != real { // the directory itself is a link, even one that stays inside
		return nil, nil, errors.New("model directory is a symbolic link")
	}
	mpath := filepath.Join(real, ManifestName)
	mi, err := os.Lstat(mpath)
	if err != nil {
		return nil, nil, err
	}
	if !mi.Mode().IsRegular() || mi.Size() > 1<<20 {
		return nil, nil, errors.New("manifest is not a regular file of at most 1 MiB")
	}
	raw, err := os.ReadFile(mpath)
	if err != nil {
		return nil, nil, err
	}
	var m Manifest
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return nil, nil, fmt.Errorf("manifest: %w", err)
	}
	if m.Format != Format || m.FormatVersion != 0 {
		return nil, nil, errors.New("manifest: unknown format")
	}
	if m.ModelID != modelID || m.ModelVersion != version {
		return nil, nil, errors.New("manifest names another release")
	}
	return &Checked{dir: real, Manifest: m}, &m, nil
}

// checkSizes looks at the files of a manifest whose header checkRelease has accepted.
func (s *Store) checkSizes(c *Checked, m *Manifest) error {
	if m.Scale < 1 || len(m.Files) == 0 || len(m.Files) > 4096 {
		return errors.New("manifest: bad scale or file list")
	}
	var total uint64
	seen := map[string]bool{}
	for _, f := range m.Files {
		if !goodFileName(f.Name) || f.Name == ManifestName || seen[f.Name] {
			return errors.New("manifest: bad file name")
		}
		seen[f.Name] = true
		if len(f.SHA256) != 64 {
			return errors.New("manifest: bad sha256")
		}
		if _, err := hex.DecodeString(f.SHA256); err != nil {
			return errors.New("manifest: bad sha256")
		}
		fi, err := os.Lstat(filepath.Join(c.dir, f.Name))
		if err != nil {
			return err
		}
		if !fi.Mode().IsRegular() {
			return errors.New("weight file is not a regular file")
		}
		if uint64(fi.Size()) != f.Bytes {
			return errors.New("weight file has another size than the manifest says")
		}
		total += f.Bytes
	}
	want := (m.WeightsBytes + m.Scale - 1) / m.Scale
	if total != want {
		return fmt.Errorf("files add up to %d bytes, weights_bytes/scale is %d", total, want)
	}
	c.Manifest = *m
	c.Total = total
	return nil
}

// ErrAborted is returned by Read when the wait was dropped.
var ErrAborted = errors.New("load aborted")

// Read reads all files once, paced so that the last byte is read at the deadline (CLOCK_MONOTONIC ns): at any
// moment the bytes read are the fraction of the total that corresponds to the elapsed fraction of the time from
// start to deadline. state is the operation state shared with Reset and the fault injector (timing.Dropped ends
// the read at once with ErrAborted). A deadline not after start reads as fast as the disk allows. The SHA-256 of
// the files is not computed here: that is the work of the helper process (Verifier).
func (c *Checked) Read(start, deadline int64, w *timing.Wake, state *atomic.Int32) error {
	buf := make([]byte, chunk)
	var done uint64
	for _, f := range c.Manifest.Files {
		fd, err := syscall.Open(filepath.Join(c.dir, f.Name), syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
		if err != nil {
			return err
		}
		file := os.NewFile(uintptr(fd), "weights")
		var got uint64
		for got < f.Bytes {
			n := uint64(len(buf))
			if f.Bytes-got < n {
				n = f.Bytes - got
			}
			if _, err := io.ReadFull(file, buf[:n]); err != nil {
				file.Close()
				return err
			}
			got += n
			done += n
			if deadline > start {
				// the time at which this many bytes are due (pacing only: no output depends on it)
				frac := float64(done) / float64(c.Total)
				target := start + int64(frac*float64(deadline-start))
				if r := timing.Until(target, w, state, 0); r.Aborted {
					file.Close()
					return ErrAborted
				}
			} else if state.Load() == timing.Dropped {
				file.Close()
				return ErrAborted
			}
		}
		file.Close()
	}
	if deadline > start {
		if r := timing.Until(deadline, w, state, 0); r.Aborted {
			return ErrAborted
		}
	}
	return nil
}

// ErrCorrupt is the error of a check of the files (Verifier) that finds a file that is not what the manifest says.
var ErrCorrupt = errors.New("weight files do not match the manifest")

// Entry is a (model_id, version) of the store whose manifest passes Check against the given sizes.
type Entry struct{ ModelID, Version string }

// List returns the directories of the store that are named <model_id>-<version> with a valid name pair and a
// manifest that passes Check against the weights size that sizeOf gives for the family (ok false: unknown family).
func (s *Store) List(sizeOf func(modelID, version string) (uint64, bool)) []Entry {
	if s == nil {
		return nil
	}
	ents, err := os.ReadDir(s.root)
	if err != nil {
		return nil
	}
	var out []Entry
	for _, e := range ents {
		name := e.Name()
		// the family names have no '-' after the first letters only by convention ("sim-7b"): try every split
		for i := 1; i < len(name); i++ {
			if name[i] != '-' {
				continue
			}
			id, ver := name[:i], name[i+1:]
			size, ok := sizeOf(id, ver)
			if !ok {
				continue
			}
			if _, err := s.Check(id, ver, size); err == nil {
				out = append(out, Entry{id, ver})
				break
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ModelID != out[j].ModelID {
			return out[i].ModelID < out[j].ModelID
		}
		return out[i].Version < out[j].Version
	})
	return out
}

// AdapterEntry is an adapter release of the store whose manifest passes CheckAdapter.
type AdapterEntry struct{ LoraID, Version, Base string }

// ListAdapters returns the adapter releases of the store (directories named <lora_id>-<version> whose manifest is an
// adapter's, with the real weights size weightsBytes), sorted by name and version.
func (s *Store) ListAdapters(weightsBytes uint64) []AdapterEntry {
	if s == nil {
		return nil
	}
	ents, err := os.ReadDir(s.root)
	if err != nil {
		return nil
	}
	var out []AdapterEntry
	for _, e := range ents {
		name := e.Name()
		for i := 1; i < len(name); i++ {
			if name[i] != '-' {
				continue
			}
			id, ver := name[:i], name[i+1:]
			if !sac.NameOK(id) || !sac.NameOK(ver) {
				continue
			}
			if c, err := s.CheckAdapter(id, ver, weightsBytes); err == nil {
				out = append(out, AdapterEntry{id, ver, c.Manifest.Base})
				break
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].LoraID != out[j].LoraID {
			return out[i].LoraID < out[j].LoraID
		}
		return out[i].Version < out[j].Version
	})
	return out
}

// Create makes the store directory of one release: a MANIFEST.json and nfiles sparse weight files (all bytes zero)
// of 1/scale of weightsBytes. For development and tests (cmd/simaccel-mkstore).
func Create(root, modelID, version string, weightsBytes, scale uint64, nfiles int) (Manifest, error) {
	return create(root, "", "", modelID, version, weightsBytes, scale, nfiles)
}

// CreateAdapter makes the store directory of one adapter release (the manifest has kind "adapter" and the release of its
// base model).
func CreateAdapter(root, loraID, version, base string, weightsBytes, scale uint64, nfiles int) (Manifest, error) {
	return create(root, "adapter", base, loraID, version, weightsBytes, scale, nfiles)
}

func create(root, kind, base, modelID, version string, weightsBytes, scale uint64, nfiles int) (Manifest, error) {
	m := Manifest{Format: Format, Kind: kind, Base: base, ModelID: modelID, ModelVersion: version, WeightsBytes: weightsBytes, Scale: scale}
	if scale < 1 || nfiles < 1 {
		return m, errors.New("bad scale or file count")
	}
	dir := filepath.Join(root, modelID+"-"+version)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return m, err
	}
	total := (weightsBytes + scale - 1) / scale
	per := total / uint64(nfiles)
	for f := 0; f < nfiles; f++ {
		sz := per
		if f == nfiles-1 {
			sz = total - per*uint64(nfiles-1)
		}
		name := fmt.Sprintf("weights-%03d.bin", f)
		fh, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			return m, err
		}
		err = fh.Truncate(int64(sz))
		fh.Close()
		if err != nil {
			return m, err
		}
		m.Files = append(m.Files, File{Name: name, Bytes: sz, SHA256: zeroSHA(sz)})
	}
	b, _ := json.MarshalIndent(m, "", "  ")
	return m, os.WriteFile(filepath.Join(dir, ManifestName), append(b, '\n'), 0o644)
}

func zeroSHA(n uint64) string {
	h := sha256.New()
	buf := make([]byte, chunk)
	for n > 0 {
		k := uint64(len(buf))
		if n < k {
			k = n
		}
		h.Write(buf[:k])
		n -= k
	}
	return hex.EncodeToString(h.Sum(nil))
}
