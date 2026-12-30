// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package raftlog

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"kvref/internal/raft"
)

// The two records differ only in the vote. Losing the second would let this
// node vote twice in one term. Pick a checksum with exactly one trailing zero.
func voteFixture(t *testing.T, legacy bool) (raft.HardState, []byte) {
	t.Helper()
	crcEnd := hsBody
	if legacy {
		crcEnd = hsLegacyRecord
	}
	record := func(hs raft.HardState) []byte {
		b := encodeHS(hs)
		if legacy {
			b = b[:hsLegacyRecord]
			binary.BigEndian.PutUint32(b, hsLegacyMagic)
			binary.BigEndian.PutUint32(b[hsPayload:], crc32.Checksum(b[:hsPayload], castagnoli))
		}
		return b
	}
	for term := uint64(1); term < 1<<16; term++ {
		voted := raft.HardState{Term: term, Vote: "n2"}
		b := record(voted)
		if b[crcEnd-1] == 0 && b[crcEnd-2] != 0 {
			data := make([]byte, hsBytes)
			copy(data, record(raft.HardState{Term: term}))
			copy(data[len(b):], b)
			return voted, data
		}
	}
	t.Fatal("no checksum ending in a zero byte")
	return raft.HardState{}, nil
}

func TestHardStateVoteCorruption(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		want, data := voteFixture(t, legacy)
		size := hsRecord
		if legacy {
			size = hsLegacyRecord
		}
		// Flip one bit in each byte, including the checksum and marker.
		for pos := size; pos < 2*size; pos++ {
			data[pos] ^= 1
			_, _, err := scanHS(data, legacy)
			var ce *CorruptionError
			if !errors.As(err, &ce) || ce.File != hsFile || ce.Offset != int64(size) {
				t.Fatalf("legacy=%v byte %d: want corruption at %d, got %v", legacy, pos, size, err)
			}
			data[pos] ^= 1
		}

		dir := t.TempDir()
		path := filepath.Join(dir, hsFile)
		data[size+13] ^= 1 // damage the saved vote while leaving the trailing zero intact
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		var ce *CorruptionError
		if h, _, err := OpenHardState(dir); h != nil || !errors.As(err, &ce) || ce.Offset != int64(size) {
			t.Fatalf("legacy=%v: accepted a damaged vote or reported the wrong error: %v", legacy, err)
		}
		data[size+13] ^= 1
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		h, got, err := OpenHardState(dir)
		if err != nil || got != want {
			t.Fatalf("legacy=%v: want %+v, got %+v, %v", legacy, want, got, err)
		}
		next := raft.HardState{Term: want.Term + 1, Vote: "n3"}
		if err := h.Save(next); err != nil {
			t.Fatal(err)
		}
		h.Close()
		h, got, err = OpenHardState(dir)
		if err != nil || got != next {
			t.Fatalf("legacy=%v after append: want %+v, got %+v, %v", legacy, next, got, err)
		}
		h.Close()
	}
}

func TestHardStatePowerCut(t *testing.T) {
	voted, data := voteFixture(t, false)
	rec := append([]byte(nil), data[hsRecord:2*hsRecord]...)
	clear(data[hsRecord:])
	for cut := 0; cut <= hsRecord; cut++ {
		copy(data[hsRecord:], rec[:cut])
		want, end := raft.HardState{Term: voted.Term}, int64(hsRecord)
		if cut >= hsBody-1 { // the missing last checksum byte is already zero
			want, end = voted, 2*hsRecord
		}
		got, off, err := scanHS(data, false)
		if err != nil || got != want || off != end {
			t.Fatalf("cut %d: want %+v at %d, got %+v at %d, %v", cut, want, end, got, off, err)
		}
	}

	// Even erasing the entire marker cannot explain a contradictory
	// checksum prefix as a power cut.
	clear(data[hsRecord+hsBody:])
	data[hsRecord+hsBody-4] ^= 1
	var ce *CorruptionError
	if _, _, err := scanHS(data, false); !errors.As(err, &ce) || ce.Offset != hsRecord {
		t.Fatalf("missing marker and bad checksum: want corruption, got %v", err)
	}

	dir := t.TempDir()
	path := filepath.Join(dir, hsFile)
	for _, cut := range []int{hsBody - 2, hsBody, hsBody + 1} {
		copy(data[hsRecord:], rec)
		clear(data[hsRecord+cut:])
		want := voted
		if cut < hsBody {
			// Another power cut interrupted cleanup of the torn payload.
			clear(data[hsRecord : hsRecord+5])
			want.Vote = ""
		}
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		h, got, err := OpenHardState(dir)
		if err != nil || got != want {
			t.Fatalf("cut %d: want %+v, got %+v, %v", cut, want, got, err)
		}
		h.Close()
		repaired, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if want == voted {
			if string(repaired[hsRecord:2*hsRecord]) != string(rec) {
				t.Fatalf("cut %d: vote was not sealed", cut)
			}
		} else if !allZero(repaired[hsRecord:]) {
			t.Fatalf("cut %d: torn slot was not cleared", cut)
		}
	}
}

func TestHardStateRequiresCompletePredecessors(t *testing.T) {
	for _, off := range []int{0, hsRecord} {
		voted, data := voteFixture(t, false)
		clear(data[off+hsBody:])
		if off > 0 {
			copy(data[off+hsRecord:], encodeHS(raft.HardState{Term: voted.Term + 1}))
		}
		_, _, err := scanHS(data, false)
		var ce *CorruptionError
		if !errors.As(err, &ce) || ce.Offset != int64(off) {
			t.Fatalf("missing marker at %d: want corruption, got %v", off, err)
		}
	}
}
