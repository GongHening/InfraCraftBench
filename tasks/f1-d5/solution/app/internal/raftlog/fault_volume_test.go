package raftlog

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestReserveSpaceFallbackPreservesExistingBytes(t *testing.T) {
	f, err := os.OpenFile(filepath.Join(t.TempDir(), "raft.log"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	prefix := []byte{9, 8, 7}
	if _, err := f.Write(prefix); err != nil {
		t.Fatal(err)
	}
	reserveUnsupported := func(int, uint32, int64, int64) error { return syscall.EOPNOTSUPP }
	const size = 768 << 10
	if err := reserveSpace(reserveUnsupported, f, size); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(f.Name())
	if err != nil || len(got) != size || !bytes.Equal(got[:len(prefix)], prefix) ||
		!bytes.Equal(got[len(prefix):], make([]byte, size-len(prefix))) {
		t.Fatalf("fallback changed the existing prefix or failed to reserve %d bytes: %v", size, err)
	}
}

func TestReserveSpaceReturnsDiskFullWithoutWriting(t *testing.T) {
	f, err := os.OpenFile(filepath.Join(t.TempDir(), "raft.log"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	reserveFull := func(int, uint32, int64, int64) error { return syscall.ENOSPC }
	if err := reserveSpace(reserveFull, f, 4096); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("reserveSpace returned %v, want ENOSPC", err)
	}
	st, err := f.Stat()
	if err != nil || st.Size() != 0 {
		t.Fatalf("disk-full fallback unexpectedly wrote to the new segment: %v", err)
	}
}
