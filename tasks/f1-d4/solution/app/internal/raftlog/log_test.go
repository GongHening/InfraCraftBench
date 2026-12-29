// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package raftlog

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"kvref/internal/raft"
)

type stableRec struct {
	mu          sync.Mutex
	index, term uint64
}

func openLog(t *testing.T, dir string) (*Log, *stableRec) {
	t.Helper()
	st := &stableRec{}
	l, err := Open(dir, true, Hooks{
		Stable: func(i, tm uint64) { st.mu.Lock(); st.index, st.term = i, tm; st.mu.Unlock() },
		Fatal:  func(ev string, err error) { panic(fmt.Sprint(ev, err)) },
	})
	if err != nil {
		t.Fatal(err)
	}
	return l, st
}

func ents(first, n, term uint64, tag string) []raft.Entry {
	var out []raft.Entry
	for i := uint64(0); i < n; i++ {
		out = append(out, raft.Entry{Index: first + i, Term: term, Data: []byte(fmt.Sprintf("%s-%d", tag, first+i))})
	}
	return out
}

func check(t *testing.T, l *Log, lo, hi uint64, want map[uint64]string) {
	t.Helper()
	got, err := l.Entries(lo, hi+1, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != int(hi-lo+1) {
		t.Fatalf("read %d entries [%d,%d], want %d", len(got), lo, hi, hi-lo+1)
	}
	for _, e := range got {
		if string(e.Data) != want[e.Index] {
			t.Fatalf("entry %d = %q, want %q", e.Index, e.Data, want[e.Index])
		}
	}
}

func TestAppendOverwriteRecover(t *testing.T) {
	dir := t.TempDir()
	l, st := openLog(t, dir)
	want := map[uint64]string{}
	add := func(es []raft.Entry, commit uint64) {
		for _, e := range es {
			want[e.Index] = string(e.Data)
		}
		l.Append(es, commit)
	}
	add(ents(1, 10, 1, "a"), 3)
	add(ents(11, 5, 1, "a"), 8)
	// A new leader overwrites from 9 on.
	for i := uint64(9); i <= 15; i++ {
		delete(want, i)
	}
	add(ents(9, 3, 2, "b"), 9)
	l.Sync()
	if st.index != 11 || st.term != 2 {
		t.Fatalf("stable %d/%d", st.index, st.term)
	}
	if l.Last() != 11 {
		t.Fatalf("last %d", l.Last())
	}
	check(t, l, 1, 11, want)
	l.Close()

	l, _ = openLog(t, dir)
	if l.Last() != 11 || l.First() != 1 || l.CommitHint() != 9 {
		t.Fatalf("recovered first %d last %d commit %d", l.First(), l.Last(), l.CommitHint())
	}
	if tm, _ := l.Term(8); tm != 1 {
		t.Fatalf("term(8) = %d", tm)
	}
	if tm, _ := l.Term(10); tm != 2 {
		t.Fatalf("term(10) = %d", tm)
	}
	check(t, l, 1, 11, want)
	// Reset after a snapshot at 20 (term 3), then continue.
	l.Reset(20, 3)
	add(ents(21, 2, 3, "c"), 21)
	l.Sync()
	l.Close()
	l, _ = openLog(t, dir)
	if b, bt, known := l.Base(); b != 20 || bt != 3 || !known || l.First() != 21 || l.Last() != 22 {
		t.Fatalf("after reset: base %d/%d/%v first %d last %d", b, bt, known, l.First(), l.Last())
	}
	check(t, l, 21, 22, want)
	l.Close()
}

// TestReadRanges: Read and Entries return exactly the entries of the current
// log in the asked range, whatever batches hold them (a later batch replaces
// the tail of an earlier one) and wherever the range starts; the byte limit
// stops after at least one entry; Entries returns data that later reads do
// not change; damage in a batch is reported.
func TestReadRanges(t *testing.T) {
	t.Run("small", func(t *testing.T) { testReadRanges(t, 60, 300, 6, 1500) })
	// Batches of hundreds of kilobytes: a read spans several windows of the log.
	t.Run("large", func(t *testing.T) { testReadRanges(t, 40, 200<<10, 4, 600<<10) })
}

func testReadRanges(t *testing.T, batches, maxData, maxEntries, maxLimit int) {
	rng := rand.New(rand.NewPCG(7, 7))
	dir := t.TempDir()
	l, _ := openLog(t, dir)
	defer l.Close()
	type rec struct {
		term uint64
		data []byte
	}
	model := map[uint64]rec{}
	last := uint64(0)
	for b := 0; b < batches; b++ {
		first := last + 1
		if last > 5 && rng.IntN(4) == 0 {
			first = last - uint64(rng.IntN(5)) // overwrite a suffix
		}
		n := 1 + rng.IntN(maxEntries)
		term := uint64(1 + b/20)
		var es []raft.Entry
		for i := 0; i < n; i++ {
			d := make([]byte, rng.IntN(maxData))
			if rng.IntN(5) == 0 {
				d = nil // an empty entry
			}
			for k := range d {
				d[k] = byte(rng.Uint32())
			}
			es = append(es, raft.Entry{Index: first + uint64(i), Term: term, Type: raft.EntryNormal, Data: d})
		}
		for i := first; i <= last; i++ {
			delete(model, i)
		}
		for _, e := range es {
			model[e.Index] = rec{e.Term, e.Data}
		}
		last = first + uint64(n) - 1
		l.Append(es, 0)
		l.Sync()
	}
	for end := time.Now().Add(10 * time.Second); l.Last() != last; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("the log ends at %d, want %d", l.Last(), last)
		}
	}
	for trial := 0; trial < 500; trial++ {
		lo := 1 + uint64(rng.IntN(int(last)))
		hi := min(lo+uint64(rng.IntN(40)), last+1)
		limit := 1 + rng.IntN(maxLimit)
		var want []uint64
		size := 0
		for i := lo; i < hi; i++ {
			s := len(model[i].data) + 32
			if len(want) > 0 && size+s > limit {
				break
			}
			want = append(want, i)
			size += s
		}
		var got []raft.Entry
		err := l.Read(lo, hi, limit, func(e *raft.Entry) {
			c := *e
			c.Data = append([]byte(nil), e.Data...)
			got = append(got, c)
		})
		if err != nil {
			t.Fatal(err)
		}
		owned, err := l.Entries(lo, hi, limit)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(want) || len(owned) != len(want) {
			t.Fatalf("[%d,%d) limit %d: read %d and %d entries, want %d", lo, hi, limit, len(got), len(owned), len(want))
		}
		l.Read(1, last+1, 1<<30, func(*raft.Entry) {}) // reuses the read buffer
		for i, idx := range want {
			m := model[idx]
			for _, e := range []raft.Entry{got[i], owned[i]} {
				if e.Index != idx || e.Term != m.term || !bytes.Equal(e.Data, m.data) {
					t.Fatalf("entry %d: got %+v, want term %d data %x", idx, e, m.term, m.data)
				}
			}
			if (len(m.data) == 0) != (owned[i].Data == nil) {
				t.Fatalf("entry %d: empty data must be nil, got %#v", idx, owned[i].Data)
			}
		}
	}
	if _, err := l.Entries(last+1, last+2, 1<<20); err == nil {
		t.Fatal("read past the end of the log")
	}
	// Damage in the body of the newest batch.
	lc := l.locs[len(l.locs)-1]
	f, err := os.OpenFile(lc.seg.path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteAt([]byte{0xA5, 0x5A}, lc.off+int64(lc.size)-trailerBytes-3); err != nil {
		t.Fatal(err)
	}
	var ce *CorruptionError
	if _, err := l.Entries(lc.first, lc.first+1, 1<<20); !errors.As(err, &ce) {
		t.Fatalf("want corruption, got %v", err)
	}
}

func TestRotateAndCompact(t *testing.T) {
	dir := t.TempDir()
	l, _ := openLog(t, dir)
	big := bytes.Repeat([]byte("x"), 1<<20)
	idx := uint64(1)
	for i := 0; i < 80; i++ { // 80 MiB: three segments
		l.Append([]raft.Entry{{Index: idx, Term: 1, Data: big}}, idx)
		idx++
	}
	l.Sync()
	segs := len(l.segs)
	if segs < 3 {
		t.Fatalf("%d segments", segs)
	}
	retired := l.segs[0].path
	first := l.Compact(50)
	if len(l.segs) >= segs || first <= 1 || first > 51 {
		t.Fatalf("compact: %d segments left, first %d", len(l.segs), first)
	}
	if _, err := l.Entries(first-1, first, 1); err == nil {
		t.Fatal("read a compacted entry")
	}
	got, err := l.Entries(first, 81, 3<<20)
	if err != nil || len(got) != 2 || got[0].Index != first {
		t.Fatalf("read after compaction: %d entries, %v", len(got), err)
	}
	if _, err := os.Stat(retired); err != nil {
		t.Fatalf("compaction removed a detached segment before reclamation: %v", err)
	}
	l.ReclaimCompacted()
	if _, err := os.Stat(retired); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("reclaim left a detached segment: %v", err)
	}
	l.Close()
	l, _ = openLog(t, dir)
	if l.First() != first || l.Last() != 80 {
		t.Fatalf("recovered first %d last %d, want %d 80", l.First(), l.Last(), first)
	}
	l.Close()
}

func TestTornTailAndCorruption(t *testing.T) {
	dir := t.TempDir()
	l, _ := openLog(t, dir)
	l.Append(ents(1, 5, 1, "a"), 0)
	l.Sync()
	l.Append(ents(6, 1, 1, "torn"), 0)
	l.Sync()
	l.Close()
	seg := l.cur.path
	off := l.locs[len(l.locs)-1].off
	size := l.locs[len(l.locs)-1].size
	data, _ := os.ReadFile(seg)
	// Tear the last batch: keep a prefix, zero the rest.
	torn := append([]byte{}, data...)
	copy(torn[off+int64(size)/2:off+int64(size)], make([]byte, size-size/2))
	os.WriteFile(seg, torn, 0o644)
	l, _ = openLog(t, dir)
	if l.Last() != 5 {
		t.Fatalf("last %d after a torn tail", l.Last())
	}
	l.Append(ents(6, 1, 1, "again"), 0)
	l.Sync()
	l.Close()
	l, _ = openLog(t, dir)
	if l.Last() != 6 {
		t.Fatalf("last %d after appending past a torn tail", l.Last())
	}
	l.Close()
	// Flip a bit in the middle of the first batch: corruption.
	data, _ = os.ReadFile(seg)
	data[60] ^= 1
	os.WriteFile(seg, data, 0o644)
	_, err := Open(dir, true, Hooks{})
	var ce *CorruptionError
	if !errors.As(err, &ce) || ce.File != filepath.Base(seg) {
		t.Fatalf("want corruption, got %v", err)
	}
}

func TestHardState(t *testing.T) {
	dir := t.TempDir()
	h, hs, err := OpenHardState(dir)
	if err != nil || hs.Term != 0 {
		t.Fatal(err, hs)
	}
	for i := uint64(1); i <= 20000; i++ { // more than one file's worth
		if err := h.Save(raft.HardState{Term: i, Vote: "n2"}); err != nil {
			t.Fatal(err)
		}
	}
	h.Close()
	h, hs, err = OpenHardState(dir)
	if err != nil || hs.Term != 20000 || hs.Vote != "n2" {
		t.Fatal(err, hs)
	}
	h.Save(raft.HardState{Term: 20001, Vote: "n3"})
	off := h.off
	h.Close()
	path := filepath.Join(dir, hsFile)
	data, _ := os.ReadFile(path)
	// Torn last record: the previous one holds.
	torn := append([]byte{}, data...)
	copy(torn[off-hsRecord+20:off], make([]byte, hsRecord-20))
	os.WriteFile(path, torn, 0o644)
	_, hs, err = OpenHardState(dir)
	if err != nil || hs.Term != 20000 {
		t.Fatalf("torn record: %v %+v", err, hs)
	}
	// A flipped bit in a complete record: corruption.
	data[off-hsRecord+5] ^= 4
	os.WriteFile(path, data, 0o644)
	if _, _, err := OpenHardState(dir); err == nil {
		t.Fatal("corrupted hard state accepted")
	}
}
