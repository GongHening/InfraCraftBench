// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package origin

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestUploadSealManifest(t *testing.T) {
	store, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Manifest("m", "v1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing version: %v", err)
	}
	if _, err := store.Put("m", "v1", "b.bin", strings.NewReader("world")); err != nil {
		t.Fatal(err)
	}
	entry, err := store.Put("m", "v1", "a.bin", strings.NewReader("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if entry.SHA256 != "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824" || entry.Bytes != 5 {
		t.Fatalf("entry %+v", entry)
	}
	if _, err := store.Manifest("m", "v1"); !errors.Is(err, ErrNotSealed) {
		t.Fatalf("draft manifest: %v", err)
	}
	m, err := store.Seal("m", "v1")
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Files) != 2 || m.Files[0].Name != "a.bin" || m.TotalBytes != 10 {
		t.Fatalf("manifest %+v", m)
	}
	data, err := store.Manifest("m", "v1")
	if err != nil || !bytes.Equal(data, m.Canonical()) {
		t.Fatalf("stored manifest differs: %v", err)
	}
	versions, err := store.Versions("m")
	if err != nil || len(versions) != 1 || !versions[0].Sealed {
		t.Fatalf("versions %+v %v", versions, err)
	}
	if _, err := store.Seal("m", "empty"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("seal unknown: %v", err)
	}
}

func TestRangeRead(t *testing.T) {
	store, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put("m", "v1", "a.bin", strings.NewReader("0123456789")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Seal("m", "v1"); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(NewServer(Config{}, store, "secret"))
	defer server.Close()
	req, _ := http.NewRequest(http.MethodGet, server.URL+"/v1/models/m/versions/v1/files/a.bin", nil)
	req.Header.Set("Range", "bytes=2-5")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent || string(body) != "2345" {
		t.Fatalf("range: %d %q", resp.StatusCode, body)
	}
	put, _ := http.NewRequest(http.MethodPut, server.URL+"/v1/models/m/versions/v2/files/a.bin", strings.NewReader("x"))
	resp, err = http.DefaultClient.Do(put)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated upload: %d", resp.StatusCode)
	}
}
