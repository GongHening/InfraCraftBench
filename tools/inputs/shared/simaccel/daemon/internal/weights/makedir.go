package weights

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sort"
)

// The weights directories that the tools of the daemon make (simaccel-mkstore --weights-dir, the tests): small files whose
// bytes are a function of the release and the name of the file, and the MANIFEST.json of the release in the canonical form.

// DemoBytes returns n bytes of the content of the file name of the release: SHA-256 in counter mode over the release, the name
// and a 32-bit little-endian counter, so that no two files of a release, and no two releases, have the same bytes.
func DemoBytes(release, name string, n int) []byte {
	out := make([]byte, 0, n+sha256.Size)
	for ctr := uint32(0); len(out) < n; ctr++ {
		var c [4]byte
		binary.LittleEndian.PutUint32(c[:], ctr)
		h := sha256.Sum256(append([]byte(release+"\x00"+name+"\x00"), c[:]...))
		out = append(out, h[:]...)
	}
	return out[:n]
}

// FileSize is a file to make and its size in bytes.
type FileSize struct {
	Name  string
	Bytes int
}

// MakeDir writes the weights directory of a release into dir: the files, with the bytes DemoBytes gives, and MANIFEST.json in
// the canonical form. kind is KindModel or KindAdapter; base is the release of the base model of an adapter and "" for a
// model. It returns the release as the device parses it from its manifest line.
func MakeDir(dir, kind, release, base string, files []FileSize) (*Release, error) {
	if len(files) == 0 {
		return nil, errors.New("a release has at least one file")
	}
	list := make([]File, 0, len(files))
	for _, f := range files {
		if !goodFileName(f.Name) || f.Name == ManifestName || f.Bytes < 0 {
			return nil, errors.New("bad file name or size")
		}
		sum := sha256.Sum256(DemoBytes(release, f.Name, f.Bytes))
		list = append(list, File{Name: f.Name, Bytes: uint64(f.Bytes), SHA256: hex.EncodeToString(sum[:])})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	raw, err := CanonicalManifest(kind, release, base, list)
	if err != nil {
		return nil, err
	}
	rel, err := ParseRelease(raw)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	for _, f := range list {
		if err := os.WriteFile(filepath.Join(dir, f.Name), DemoBytes(release, f.Name, int(f.Bytes)), 0o644); err != nil {
			return nil, err
		}
	}
	if err := os.WriteFile(filepath.Join(dir, ManifestName), raw, 0o644); err != nil {
		return nil, err
	}
	return rel, nil
}
