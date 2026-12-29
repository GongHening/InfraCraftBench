// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package origin

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"bramble/internal/manifest"
)

var (
	ErrNotFound    = errors.New("not found")
	ErrNotSealed   = errors.New("version is not sealed")
	ErrEmpty       = errors.New("version has no files")
	ErrInvalidName = errors.New("invalid name")
)

// versionState is persisted as version.json next to the files directory.
type versionState struct {
	Sealed   bool         `json:"sealed"`
	SealedAt int64        `json:"sealed_at_ms,omitempty"`
	Manifest *manifest.V1 `json:"manifest,omitempty"`
}

// VersionInfo is one row of the version listing.
type VersionInfo struct {
	Sealed     bool   `json:"sealed"`
	TotalBytes int64  `json:"total_bytes"`
	Version    string `json:"version"`
}

// Store keeps uploaded weight files on the local disk:
//
//	<root>/models/<model>/<version>/files/<name>
//	<root>/models/<model>/<version>/version.json
type Store struct {
	root string
	mu   sync.Mutex
}

func OpenStore(root string) (*Store, error) {
	if err := os.MkdirAll(filepath.Join(root, "models"), 0o755); err != nil {
		return nil, err
	}
	return &Store{root: root}, nil
}

func (s *Store) versionDir(model, version string) string {
	return filepath.Join(s.root, "models", model, version)
}

func (s *Store) loadState(model, version string) (versionState, error) {
	var st versionState
	data, err := os.ReadFile(filepath.Join(s.versionDir(model, version), "version.json"))
	if errors.Is(err, os.ErrNotExist) {
		if _, statErr := os.Stat(s.versionDir(model, version)); statErr == nil {
			return st, nil // draft with uploads but never sealed
		}
		return st, ErrNotFound
	}
	if err != nil {
		return st, err
	}
	err = json.Unmarshal(data, &st)
	return st, err
}

func (s *Store) saveState(model, version string, st versionState) error {
	data, err := json.Marshal(st)
	if err != nil {
		return err
	}
	path := filepath.Join(s.versionDir(model, version), "version.json")
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func checkNames(model, version string) error {
	if !manifest.ValidModel(model) || !manifest.ValidVersion(version) {
		return ErrInvalidName
	}
	return nil
}

// Put stores one file. Uploads go to a temporary file and are renamed into place.
func (s *Store) Put(model, version, name string, body io.Reader) (manifest.FileEntry, error) {
	if err := checkNames(model, version); err != nil || !manifest.ValidFileName(name) {
		return manifest.FileEntry{}, ErrInvalidName
	}
	dir := filepath.Join(s.versionDir(model, version), "files")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return manifest.FileEntry{}, err
	}
	tmp, err := os.CreateTemp(s.versionDir(model, version), ".upload-*")
	if err != nil {
		return manifest.FileEntry{}, err
	}
	defer os.Remove(tmp.Name())
	hash := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, hash), body)
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return manifest.FileEntry{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, stErr := s.loadState(model, version)
	if stErr == nil && st.Sealed {
		// Hotfix uploads (OPS-212) are allowed so on-call can patch a broken shard
		// without bumping the version; re-seal afterwards to refresh the manifest.
		log.Printf("origin: replacing %s in sealed version %s/%s", name, model, version)
	}
	if err := os.Rename(tmp.Name(), filepath.Join(dir, name)); err != nil {
		return manifest.FileEntry{}, err
	}
	return manifest.FileEntry{Bytes: n, Name: name, SHA256: hex.EncodeToString(hash.Sum(nil))}, nil
}

func hashFile(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// Seal computes the manifest from the files on disk and marks the version sealed.
func (s *Store) Seal(model, version string) (manifest.V1, error) {
	if err := checkNames(model, version); err != nil {
		return manifest.V1{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.loadState(model, version)
	if err != nil {
		return manifest.V1{}, err
	}
	entries, err := os.ReadDir(filepath.Join(s.versionDir(model, version), "files"))
	if errors.Is(err, os.ErrNotExist) {
		return manifest.V1{}, ErrEmpty
	}
	if err != nil {
		return manifest.V1{}, err
	}
	m := manifest.V1{Model: model, Version: version, Files: []manifest.FileEntry{}}
	for _, e := range entries {
		if !e.Type().IsRegular() || !manifest.ValidFileName(e.Name()) {
			continue
		}
		digest, n, err := hashFile(filepath.Join(s.versionDir(model, version), "files", e.Name()))
		if err != nil {
			return manifest.V1{}, err
		}
		m.Files = append(m.Files, manifest.FileEntry{Bytes: n, Name: e.Name(), SHA256: digest})
		m.TotalBytes += n
	}
	if len(m.Files) == 0 {
		return manifest.V1{}, ErrEmpty
	}
	m.SortFiles()
	st.Sealed = true
	st.SealedAt = time.Now().UnixMilli()
	st.Manifest = &m
	if err := s.saveState(model, version, st); err != nil {
		return manifest.V1{}, err
	}
	return m, nil
}

// Versions lists the versions of one model, sorted by name.
func (s *Store) Versions(model string) ([]VersionInfo, error) {
	if !manifest.ValidModel(model) {
		return nil, ErrInvalidName
	}
	entries, err := os.ReadDir(filepath.Join(s.root, "models", model))
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []VersionInfo{}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		st, err := s.loadState(model, e.Name())
		if err != nil {
			continue
		}
		info := VersionInfo{Version: e.Name(), Sealed: st.Sealed}
		if st.Manifest != nil {
			info.TotalBytes = st.Manifest.TotalBytes
		}
		out = append(out, info)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Version < out[j].Version })
	return out, nil
}

// Manifest returns the canonical v1 manifest of a sealed version.
func (s *Store) Manifest(model, version string) ([]byte, error) {
	if err := checkNames(model, version); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.loadState(model, version)
	if err != nil {
		return nil, err
	}
	if !st.Sealed || st.Manifest == nil {
		return nil, ErrNotSealed
	}
	return st.Manifest.Canonical(), nil
}

// OpenFile opens a file of a sealed version for reading.
func (s *Store) OpenFile(model, version, name string) (*os.File, error) {
	if err := checkNames(model, version); err != nil || !manifest.ValidFileName(name) {
		return nil, ErrInvalidName
	}
	s.mu.Lock()
	st, err := s.loadState(model, version)
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if !st.Sealed {
		return nil, ErrNotSealed
	}
	f, err := os.Open(filepath.Join(s.versionDir(model, version), "files", name))
	if err != nil {
		return nil, fmt.Errorf("open %s/%s/%s: %v", model, version, name, err)
	}
	return f, nil
}
