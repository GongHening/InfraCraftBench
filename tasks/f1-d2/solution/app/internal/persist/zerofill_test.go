// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package persist

// Zero-filling of the segments (zerofill.go) and the hurry that cuts it short (wal.go).
//
// The tests see what zeroFill does through the seams of zerofill.go (the writes and syncs, in order, and a clock of their
// own), and the volume through fallocate (admission_test.go). Segments are SegmentBytes = 2 KiB (TestMain), so the tests
// zero-fill them in chunks of 512 bytes, and a fill that a test holds back is held at a chunk, one at a time (stepNext).

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"kvref/internal/engine"
)

// zeroEvent is one write or sync zeroFill did (or was about to do) to a file.
type zeroEvent struct {
	file string // base name of the file
	kind string // "write", "fdatasync" or "sync"
	off  int64  // write: where
	n    int64  // write: how much
	zero bool   // write: all of it zeros
	at   time.Time
}

// zeroTrace records what zeroFill does, on the clock of the test or, with fakeClock, on a clock of its own that only
// sleeping and the costs set below move. hook, if set, sees every event before it takes effect: it may inspect the
// file, stall or fail it.
type zeroTrace struct {
	mu                  sync.Mutex
	clock               time.Time
	fake                bool
	writeCost, syncCost time.Duration // time an operation takes on the fake clock
	sleeps              []time.Duration
	events              []zeroEvent
	hook                func(ev zeroEvent, f *os.File) error
	onSleep             func() // called when zeroFill sleeps, before the clock moves
	tokens              chan struct{}
	gate                chan struct{}
	released            sync.Once
}

func newZeroTrace() *zeroTrace {
	return &zeroTrace{gate: make(chan struct{}), tokens: make(chan struct{}, 1024)}
}

func (z *zeroTrace) fakeClock(start time.Time) *zeroTrace {
	z.fake, z.clock = true, start
	return z
}

// release lets every stall go, now and later.
func (z *zeroTrace) release() { z.released.Do(func() { close(z.gate) }) }

// stepNext holds every write of the next segment back until a token is granted (or release): the fill goes one chunk
// per token.
func (z *zeroTrace) stepNext() {
	z.hook = func(ev zeroEvent, f *os.File) error {
		if ev.file == "wal-next.tmp" && ev.kind == "write" {
			select {
			case <-z.tokens:
			case <-z.gate:
			}
		}
		return nil
	}
}

func (z *zeroTrace) grant(n int) {
	for i := 0; i < n; i++ {
		z.tokens <- struct{}{}
	}
}

func (z *zeroTrace) now() time.Time {
	z.mu.Lock()
	defer z.mu.Unlock()
	if !z.fake {
		return time.Now()
	}
	return z.clock
}

func (z *zeroTrace) sleep(d time.Duration) {
	z.mu.Lock()
	on := z.onSleep
	z.mu.Unlock()
	if on != nil {
		on()
	}
	z.mu.Lock()
	z.sleeps = append(z.sleeps, d)
	z.clock = z.clock.Add(d)
	fake := z.fake
	z.mu.Unlock()
	if !fake {
		time.Sleep(d)
	}
}

// record logs an event and runs the hook on it; the operation takes effect only if that returns nil.
func (z *zeroTrace) record(f *os.File, kind string, off int64, b []byte) error {
	ev := zeroEvent{file: filepath.Base(f.Name()), kind: kind, off: off, n: int64(len(b)), zero: isZero(b), at: z.now()}
	z.mu.Lock()
	z.events = append(z.events, ev)
	hook := z.hook
	z.mu.Unlock()
	if hook != nil {
		return hook(ev, f)
	}
	return nil
}

func (z *zeroTrace) advance(d time.Duration) {
	z.mu.Lock()
	if z.fake {
		z.clock = z.clock.Add(d)
	}
	z.mu.Unlock()
}

// of returns the events on the files with this name.
func (z *zeroTrace) of(name string) []zeroEvent {
	z.mu.Lock()
	defer z.mu.Unlock()
	var out []zeroEvent
	for _, ev := range z.events {
		if ev.file == name {
			out = append(out, ev)
		}
	}
	return out
}

// fills returns the events on wal-next.tmp, one slice for each fill (each ends with its Sync; the last may be under way).
func (z *zeroTrace) fills() [][]zeroEvent {
	var out [][]zeroEvent
	var cur []zeroEvent
	for _, ev := range z.of("wal-next.tmp") {
		cur = append(cur, ev)
		if ev.kind == "sync" {
			out, cur = append(out, cur), nil
		}
	}
	if len(cur) > 0 {
		out = append(out, cur)
	}
	return out
}

func (z *zeroTrace) count(name string) int { return len(z.of(name)) }

func writesOf(evs []zeroEvent) (n int) {
	for _, ev := range evs {
		if ev.kind == "write" {
			n++
		}
	}
	return
}

// useZeroTrace makes z what zeroFill writes, syncs and tells the time with, for the stores the test opens. The seams are
// replaced with preallocMu held, which waits for a zero-fill in progress, so z lets its stalls go first when the test ends.
// Call it after the other use* helpers (their cleanups take preallocMu, so this one must run first).
func useZeroTrace(t testing.TB, z *zeroTrace) {
	t.Helper()
	preallocMu.Lock()
	oldWrite, oldSync, oldNow, oldSleep := zeroWrite, zeroSync, zeroNow, zeroSleep
	zeroWrite = func(f *os.File, b []byte, off int64) (int, error) {
		if err := z.record(f, "write", off, b); err != nil {
			return 0, err
		}
		z.advance(z.writeCost)
		return f.WriteAt(b, off)
	}
	zeroSync = func(f *os.File, full bool) error {
		kind := "fdatasync"
		if full {
			kind = "sync"
		}
		if err := z.record(f, kind, 0, nil); err != nil {
			return err
		}
		z.advance(z.syncCost)
		if full {
			return f.Sync()
		}
		return syscall.Fdatasync(int(f.Fd()))
	}
	zeroNow, zeroSleep = z.now, z.sleep
	preallocMu.Unlock()
	t.Cleanup(func() {
		z.release()
		preallocMu.Lock()
		zeroWrite, zeroSync, zeroNow, zeroSleep = oldWrite, oldSync, oldNow, oldSleep
		preallocMu.Unlock()
	})
}

// useZeroKnobs sets the size of the chunks and the rate of the zero-fill.
func useZeroKnobs(t testing.TB, chunk, rate int64) {
	t.Helper()
	preallocMu.Lock()
	oldChunk, oldRate := zeroChunk, zeroRate
	zeroChunk, zeroRate = chunk, rate
	preallocMu.Unlock()
	t.Cleanup(func() {
		preallocMu.Lock()
		zeroChunk, zeroRate = oldChunk, oldRate
		preallocMu.Unlock()
	})
}

// slowRetry makes the stores opened from now on retry a refused preallocation only once an hour: the preallocations of
// the test are those the log starts itself.
func slowRetry(t testing.TB) {
	t.Helper()
	old := retryEvery
	retryEvery = time.Hour
	t.Cleanup(func() { retryEvery = old })
}

// dirtyFile makes a file of size bytes of junk.
func dirtyFile(t testing.TB, size int64) *os.File {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "segment")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	if _, err := f.Write(bytes.Repeat([]byte{0xAA}, int(size))); err != nil {
		t.Fatal(err)
	}
	return f
}

func readAll(t testing.TB, f *os.File) []byte {
	t.Helper()
	b, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// checkFill holds the events of one zero-fill to the rules: (write, fdatasync)* then the Sync, the writes tile the file
// from 0 in order, each of zeros and of at most chunk bytes. With complete, they tile all size bytes. It returns the writes.
func checkFill(t testing.TB, evs []zeroEvent, size, chunk int64, complete bool) []zeroEvent {
	t.Helper()
	var writes []zeroEvent
	off := int64(0)
	for i, ev := range evs {
		switch ev.kind {
		case "write":
			if ev.off != off || ev.n <= 0 || ev.n > chunk || !ev.zero {
				t.Fatalf("event %d: write of %d bytes at %d (zeros: %v), want at most %d bytes of zeros at %d", i, ev.n, ev.off, ev.zero, chunk, off)
			}
			if i+1 == len(evs) || evs[i+1].kind != "fdatasync" {
				t.Fatalf("event %d: no fdatasync after the write", i)
			}
			off += ev.n
			writes = append(writes, ev)
		case "fdatasync":
			if i == 0 || evs[i-1].kind != "write" {
				t.Fatalf("event %d: fdatasync that does not follow a write", i)
			}
		case "sync":
			if i != len(evs)-1 {
				t.Fatalf("event %d of %d: the Sync is not the last", i, len(evs))
			}
		default:
			t.Fatalf("event %d: %q", i, ev.kind)
		}
	}
	if len(evs) == 0 || evs[len(evs)-1].kind != "sync" {
		t.Fatalf("no Sync at the end of %d events", len(evs))
	}
	if complete && off != size {
		t.Fatalf("%d of %d bytes written", off, size)
	}
	if off > size {
		t.Fatalf("%d bytes written to a file of %d", off, size)
	}
	return writes
}

// TestZeroFillDefaults: the settings the server runs with are 1 MiB chunks at 64 MiB/s.
func TestZeroFillDefaults(t *testing.T) {
	if zeroChunk != 1<<20 || zeroRate != 64<<20 {
		t.Fatalf("chunk %d, rate %d bytes/s: want 1 MiB, 64 MiB/s", zeroChunk, zeroRate)
	}
}

// TestZeroFillWritesZerosOverTheWholeFile: a file of junk is zeros afterwards, written in order in chunks of at most
// zeroChunk (the last one short when the size is not a multiple), an fdatasync after every chunk, and the full Sync is the
// last event. A file smaller than a chunk is one write.
func TestZeroFillWritesZerosOverTheWholeFile(t *testing.T) {
	z := newZeroTrace().fakeClock(time.Unix(1000, 0))
	useZeroTrace(t, z)
	useZeroKnobs(t, 1<<20, 64<<20)
	for _, c := range []struct {
		size   int64
		writes []int64
	}{
		{4 << 20, []int64{1 << 20, 1 << 20, 1 << 20, 1 << 20}},
		{2<<20 + 100, []int64{1 << 20, 1 << 20, 100}},
		{300, []int64{300}},
	} {
		f := dirtyFile(t, c.size)
		if err := zeroFill(f, c.size, nil, nil); err != nil {
			t.Fatal(err)
		}
		if b := readAll(t, f); int64(len(b)) != c.size || !isZero(b) {
			t.Fatalf("size %d: the file is not zeros, or not of its size (%d)", c.size, len(b))
		}
		evs := z.of(filepath.Base(f.Name()))
		var got []int64
		for _, w := range checkFill(t, evs, c.size, 1<<20, true) {
			got = append(got, w.n)
		}
		if fmt.Sprint(got) != fmt.Sprint(c.writes) {
			t.Fatalf("size %d: writes of %v, want %v", c.size, got, c.writes)
		}
		if len(evs) != 2*len(c.writes)+1 {
			t.Fatalf("size %d: %d events, want a write and an fdatasync for each chunk and the Sync", c.size, len(evs))
		}
	}
}

// TestZeroFillIsPacedByTheRate: on a fake clock, the first write starts at once and every later one no sooner than
// n/zeroRate after the previous one started (here 10 ms for 512 bytes), sleeping the rest in slices of at most zeroStep.
func TestZeroFillIsPacedByTheRate(t *testing.T) {
	t0 := time.Unix(1000, 0)
	z := newZeroTrace().fakeClock(t0)
	z.writeCost = 3 * time.Millisecond
	useZeroTrace(t, z)
	useZeroKnobs(t, 512, 512*100)
	f := dirtyFile(t, 2048)
	if err := zeroFill(f, 2048, nil, nil); err != nil {
		t.Fatal(err)
	}
	writes := checkFill(t, z.of(filepath.Base(f.Name())), 2048, 512, true)
	for i, w := range writes {
		if want := t0.Add(time.Duration(i) * 10 * time.Millisecond); !w.at.Equal(want) {
			t.Fatalf("write %d starts at +%v, want +%v", i, w.at.Sub(t0), want.Sub(t0))
		}
	}
	var total time.Duration
	for _, d := range z.sleeps {
		if d <= 0 || d > zeroStep {
			t.Fatalf("a sleep of %v: want slices of at most %v", d, zeroStep)
		}
		total += d
	}
	if total != 21*time.Millisecond { // 10 ms less the 3 ms the write took, three times
		t.Fatalf("slept %v in all (%d sleeps), want 21 ms", total, len(z.sleeps))
	}
}

// TestZeroFillDoesNotMakeUpForASlowWrite: a write that takes longer than its share (here 25 ms for a 10 ms share) is not
// followed by a burst: the next one starts when it is done, and the one after is again a full period behind it.
func TestZeroFillDoesNotMakeUpForASlowWrite(t *testing.T) {
	t0 := time.Unix(1000, 0)
	z := newZeroTrace().fakeClock(t0)
	useZeroTrace(t, z)
	useZeroKnobs(t, 512, 512*100)
	calls := 0
	z.hook = func(ev zeroEvent, f *os.File) error {
		if ev.kind == "write" {
			if calls++; calls == 1 {
				z.advance(25 * time.Millisecond) // the first write is slow
			}
		}
		return nil
	}
	f := dirtyFile(t, 2048)
	if err := zeroFill(f, 2048, nil, nil); err != nil {
		t.Fatal(err)
	}
	writes := checkFill(t, z.of(filepath.Base(f.Name())), 2048, 512, true)
	want := []time.Duration{0, 25 * time.Millisecond, 35 * time.Millisecond, 45 * time.Millisecond}
	for i, w := range writes {
		if got := w.at.Sub(t0); got != want[i] {
			t.Fatalf("write %d starts at +%v, want +%v (writes at %v)", i, got, want[i], want)
		}
	}
}

// TestZeroFillHoldsItsRateForAnyShape: random sizes, chunks, rates and disks (a write and a sync take time on the clock of
// the test): the writes tile the file, and a write starts when the rate allows and the disk is free, not sooner (no burst
// to make up for a slow disk) and not later (no needless sleep).
func TestZeroFillHoldsItsRateForAnyShape(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 8))
	for trial := 0; trial < 200; trial++ {
		size := int64(1 + rng.IntN(300<<10))
		chunk := int64(1 + rng.IntN(64<<10))
		rate := int64(64<<10 + rng.IntN(32<<20))
		start := time.Unix(5000, 0)
		z := newZeroTrace().fakeClock(start)
		z.writeCost, z.syncCost = time.Duration(rng.IntN(3000))*time.Microsecond, time.Duration(rng.IntN(60))*time.Millisecond
		useZeroTrace(t, z)
		useZeroKnobs(t, chunk, rate)
		f := dirtyFile(t, size)
		if err := zeroFill(f, size, nil, nil); err != nil {
			t.Fatal(err)
		}
		what := fmt.Sprintf("trial %d: %d bytes in chunks of %d, %d bytes/s", trial, size, chunk, rate)
		if b := readAll(t, f); int64(len(b)) != size || !isZero(b) {
			t.Fatalf("%s: the file is not zeros", what)
		}
		evs := z.of(filepath.Base(f.Name()))
		checkFill(t, evs, size, chunk, true)
		// A write starts at the later of the end of the one before (and of the fdatasync that followed it) and the time
		// the rate allows (the start of the one before and its share of a second).
		ready := start
		for _, ev := range evs {
			if ev.kind != "write" {
				continue
			}
			if !ev.at.Equal(ready) {
				t.Fatalf("%s: the write at %d starts at +%v, want +%v", what, ev.off, ev.at.Sub(start), ready.Sub(start))
			}
			end := ev.at.Add(z.writeCost + z.syncCost)
			ready = ev.at.Add(time.Duration(ev.n) * time.Second / time.Duration(rate))
			if end.After(ready) {
				ready = end
			}
		}
	}
}

// TestZeroFillSettingsOfZeroDoNotSpin: a chunk or a rate of 0 (a test, never the server, can set one) is taken as 1: the
// zero-fill neither loops for ever nor divides by zero.
func TestZeroFillSettingsOfZeroDoNotSpin(t *testing.T) {
	z := newZeroTrace().fakeClock(time.Unix(1000, 0))
	useZeroTrace(t, z)
	useZeroKnobs(t, 0, 0)
	const size = 8
	f := dirtyFile(t, size)
	done := make(chan error, 1)
	go func() { done <- zeroFill(f, size, nil, nil) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the zero-fill does not end")
	}
	if b := readAll(t, f); !isZero(b) {
		t.Fatal("the file is not zeros")
	}
}

// TestZeroFillStopsWhenAsked: when stop turns true the fill writes no more and only Syncs (once, as the last event),
// returns nil, and leaves the rest of the file as it was. It is asked before every chunk and again after the sleep for the
// rate, and from the start: then nothing is written, and the Sync is the only event.
func TestZeroFillStopsWhenAsked(t *testing.T) {
	for _, c := range []struct {
		name   string
		writes int // writes before the fill ends
		stop   func(z *zeroTrace, slept *atomic.Bool) func() bool
	}{
		{"from the start", 0, func(z *zeroTrace, _ *atomic.Bool) func() bool { return func() bool { return true } }},
		{"after two chunks", 2, func(z *zeroTrace, _ *atomic.Bool) func() bool {
			return func() bool { return writesOf(z.of("seg")) >= 2 }
		}},
		{"during the sleep for the rate", 1, func(z *zeroTrace, slept *atomic.Bool) func() bool {
			z.onSleep = func() { slept.Store(true) }
			return slept.Load
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			z := newZeroTrace().fakeClock(time.Unix(1000, 0))
			useZeroTrace(t, z)
			useZeroKnobs(t, 512, 512*100)
			dir := t.TempDir()
			f, err := os.Create(filepath.Join(dir, "seg"))
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			f.Write(bytes.Repeat([]byte{0xAA}, 2048))
			var slept atomic.Bool
			if err := zeroFill(f, 2048, c.stop(z, &slept), nil); err != nil {
				t.Fatal(err)
			}
			evs := z.of("seg")
			writes := checkFill(t, evs, 2048, 512, false)
			if len(writes) != c.writes {
				t.Fatalf("%d writes, want %d", len(writes), c.writes)
			}
			syncs := 0
			for _, ev := range evs {
				if ev.kind == "sync" {
					syncs++
				}
			}
			if syncs != 1 {
				t.Fatalf("%d full Syncs, want 1", syncs)
			}
			b := readAll(t, f)
			cut := c.writes * 512
			if len(b) != 2048 || !isZero(b[:cut]) || !bytes.Equal(b[cut:], bytes.Repeat([]byte{0xAA}, 2048-cut)) {
				t.Fatalf("the file is not %d bytes of zeros and then junk as it was", cut)
			}
		})
	}
}

// TestZeroFillReturnsTheFirstError: a write, an fdatasync or the last Sync that fails ends the zero-fill with that error,
// and nothing is written or synced after it.
func TestZeroFillReturnsTheFirstError(t *testing.T) {
	errInjected := errors.New("injected")
	for _, c := range []struct {
		name string
		at   func(ev zeroEvent, n int) bool // n: events so far, counting ev
		want int                            // events when it stops
	}{
		{"first write", func(ev zeroEvent, n int) bool { return n == 1 }, 1},
		{"third write", func(ev zeroEvent, n int) bool { return ev.kind == "write" && n == 5 }, 5},
		{"an fdatasync", func(ev zeroEvent, n int) bool { return ev.kind == "fdatasync" && n == 4 }, 4},
		{"the last Sync", func(ev zeroEvent, n int) bool { return ev.kind == "sync" }, 9},
	} {
		z := newZeroTrace().fakeClock(time.Unix(1000, 0))
		n := 0
		z.hook = func(ev zeroEvent, f *os.File) error {
			if n++; c.at(ev, n) {
				return errInjected
			}
			return nil
		}
		useZeroTrace(t, z)
		useZeroKnobs(t, 512, 64<<20)
		f := dirtyFile(t, 2048)
		if err := zeroFill(f, 2048, nil, nil); !errors.Is(err, errInjected) {
			t.Fatalf("%s: %v, want the injected error", c.name, err)
		}
		if got := len(z.of(filepath.Base(f.Name()))); got != c.want {
			t.Fatalf("%s: %d events, want %d: the zero-fill went on after the error", c.name, got, c.want)
		}
	}
}

// failNext makes the first n events of this kind on the file with this name fail with EIO. With closeFile the file is
// closed as well: nothing can sync it afterwards, as when the volume is gone.
func failNext(z *zeroTrace, file, kind string, n int32, closeFile bool) *atomic.Int32 {
	var failed atomic.Int32
	z.hook = func(ev zeroEvent, f *os.File) error {
		if ev.file == file && ev.kind == kind && failed.Load() < n {
			failed.Add(1)
			if closeFile {
				f.Close()
			}
			return syscall.EIO
		}
		return nil
	}
	return &failed
}

// filling reports whether the log is preallocating a segment.
func filling(w *WAL) bool { w.mu.Lock(); defer w.mu.Unlock(); return w.filling }

// TestFailedZeroFillLeavesAUsableSegment: a write, an fdatasync or the last Sync of the zero-fill of the next segment
// fails, but the space is reserved and the file syncs. The segment is the next one all the same, as good as one that was
// never filled: the log is not full (a failed fill is not a full volume), no write is answered NO_SPACE, the writes go on
// across the segment boundary, and they survive a restart.
func TestFailedZeroFillLeavesAUsableSegment(t *testing.T) {
	for _, kind := range []string{"write", "fdatasync", "sync"} {
		t.Run(kind, func(t *testing.T) {
			z := newZeroTrace()
			failed := failNext(z, "wal-next.tmp", kind, 1, false)
			useZeroKnobs(t, 512, 64<<20)
			slowRetry(t)
			useZeroTrace(t, z)
			dir := t.TempDir()
			st, eng := openWith(t, dir, Hooks{})
			w := st.WAL
			waitFor(t, "the next segment", 5*time.Second, func() bool { return nextSegment(w) })
			if failed.Load() != 1 || w.Full() || filling(w) {
				t.Fatalf("failed %d, full %v, filling %v: want a next segment and a log that is not full", failed.Load(), w.Full(), filling(w))
			}
			for _, k := range []string{"a", "b", "c"} { // a, b: across the boundary
				if r := putN(eng, k, big); r.res != engine.OK {
					t.Fatalf("PUT %s: result %d", k, r.res)
				} else {
					mustBeDurable(t, w, r.lsn, "PUT "+k)
				}
			}
			if n := segmentCount(w); n < 2 {
				t.Fatalf("%d segments: the log did not move into the segment of the failed fill", n)
			}
			closeStore(st)
			st2, eng2, err := openStore(dir, true)
			if err != nil {
				t.Fatal(err)
			}
			defer closeStore(st2)
			for _, k := range []string{"a", "b", "c"} {
				if _, v, res, _ := eng2.Get([]byte(k)); res != engine.OK || len(v) != big {
					t.Fatalf("after a restart GET %s: result %d, %d bytes", k, res, len(v))
				}
			}
		})
	}
}

// TestFailedZeroFillWithAFailedSyncIsARefusedReservation: the zero-fill fails and the file cannot be synced either (it is
// closed under it), twice. As after a refusal by the volume the attempt removes its file, the log is full and not filling,
// a write that does not fit is answered NO_SPACE without effect while the ones that fit are durable, and the next attempt
// (the log makes one after a batch in a segment a quarter full) works: the write goes through, across the segment boundary,
// and survives a restart.
func TestFailedZeroFillWithAFailedSyncIsARefusedReservation(t *testing.T) {
	for _, kind := range []string{"write", "fdatasync", "sync"} {
		t.Run(kind, func(t *testing.T) {
			z := newZeroTrace()
			failed := failNext(z, "wal-next.tmp", kind, 2, true)
			useZeroKnobs(t, 512, 64<<20)
			slowRetry(t)
			useZeroTrace(t, z)
			dir := t.TempDir()
			st, eng := openWith(t, dir, Hooks{})
			w := st.WAL
			waitFor(t, "the first attempt to fail", 5*time.Second, func() bool { return failed.Load() == 1 && !filling(w) && w.Full() })
			a := putN(eng, "a", big) // fits; its batch makes the log try again
			if a.res != engine.OK {
				t.Fatalf("PUT a: result %d", a.res)
			}
			mustBeDurable(t, w, a.lsn, "PUT a")
			waitFor(t, "the second attempt to fail", 5*time.Second, func() bool { return failed.Load() == 2 && !filling(w) })
			if _, err := os.Stat(filepath.Join(dir, "wal-next.tmp")); !os.IsNotExist(err) {
				t.Fatalf("the failed segment is still there: %v", err)
			}
			if !w.Full() || nextSegment(w) {
				t.Fatalf("full %v, next segment %v: want a log that is full", w.Full(), nextSegment(w))
			}
			select {
			case r := <-putAsync(eng, "b", big):
				if r.res != engine.NoSpace {
					t.Fatalf("PUT b, which does not fit: result %d, want NoSpace", r.res)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("PUT b waited: with the segment lost it must be answered NO_SPACE")
			}
			if _, _, res, _ := eng.Get([]byte("b")); res != engine.NotFound {
				t.Fatalf("the refused PUT left a trace: GET b is %d", res)
			}
			mustPut(t, eng, st, "c", 10) // a batch behind the quarter mark: the log tries again, and now it works
			waitFor(t, "the next segment", 5*time.Second, func() bool { return nextSegment(w) })
			if w.Full() {
				t.Fatal("the log is still full after a zero-fill worked")
			}
			b := putN(eng, "b", big)
			if b.res != engine.OK {
				t.Fatalf("PUT b once the segment is there: result %d", b.res)
			}
			mustBeDurable(t, w, b.lsn, "PUT b")
			closeStore(st)
			st2, eng2, err := openStore(dir, true)
			if err != nil {
				t.Fatal(err)
			}
			defer closeStore(st2)
			for _, k := range []string{"a", "b"} {
				if _, v, res, _ := eng2.Get([]byte(k)); res != engine.OK || len(v) != big {
					t.Fatalf("after a restart GET %s: result %d, %d bytes", k, res, len(v))
				}
			}
		})
	}
}

// TestFailedZeroFillOfTheFirstSegmentStillOpens: a zero-fill of the first segment that fails (in a write, an fdatasync or
// the last Sync) leaves a segment as good as an unfilled one: Open works, the log is usable and survives a restart.
func TestFailedZeroFillOfTheFirstSegmentStillOpens(t *testing.T) {
	for _, kind := range []string{"write", "fdatasync", "sync"} {
		t.Run(kind, func(t *testing.T) {
			z := newZeroTrace()
			failed := failNext(z, segName(1), kind, 1, false)
			useZeroKnobs(t, 512, 64<<20)
			slowRetry(t)
			useZeroTrace(t, z)
			dir := t.TempDir()
			st, eng, err := openStore(dir, true)
			if err != nil || st == nil {
				t.Fatalf("Open: %v (store %v)", err, st)
			}
			if failed.Load() != 1 {
				t.Fatalf("%d failures injected, want 1", failed.Load())
			}
			mustPut(t, eng, st, "a", 10)
			closeStore(st)
			st2, eng2, err := openStore(dir, true)
			if err != nil {
				t.Fatal(err)
			}
			defer closeStore(st2)
			if _, v, res, _ := eng2.Get([]byte("a")); res != engine.OK || len(v) != 10 {
				t.Fatalf("after a restart GET a: result %d, %d bytes", res, len(v))
			}
		})
	}
}

// TestFailedZeroFillAndSyncOfTheFirstSegmentFailsOpen: when the zero-fill of the first segment fails and the file cannot
// be synced either, Open returns an error (never a nil store with a nil error) and leaves no segment; Open works once the
// volume does.
func TestFailedZeroFillAndSyncOfTheFirstSegmentFailsOpen(t *testing.T) {
	z := newZeroTrace()
	failed := failNext(z, segName(1), "write", 1, true)
	useZeroKnobs(t, 512, 64<<20)
	slowRetry(t)
	useZeroTrace(t, z)
	dir := t.TempDir()
	st, _, err := openStore(dir, true)
	if failed.Load() != 1 {
		t.Fatalf("%d failures injected, want 1", failed.Load())
	}
	if err == nil {
		t.Fatalf("Open returned no error (store %v) though the first segment could neither be filled nor synced", st)
	}
	if segs, _ := listSegments(dir); len(segs) != 0 {
		t.Fatalf("segments %v left after the failed Open", segs)
	}
	st, eng, err := openStore(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStore(st)
	mustPut(t, eng, st, "a", 10)
}

// TestFirstSegmentIsZeroFilledBeforeOpenReturns: the segment a new log starts in is zero-filled completely, and synced,
// when Open returns (stop is nil: it is never hurried), even though the log is in use the moment Open returns.
func TestFirstSegmentIsZeroFilledBeforeOpenReturns(t *testing.T) {
	z := newZeroTrace()
	z.stepNext() // the next segment is held back; the first must not be
	useZeroKnobs(t, 512, 64<<20)
	useZeroTrace(t, z)
	slowRetry(t)
	dir := t.TempDir()
	st, _ := openWith(t, dir, Hooks{})
	evs := z.of(segName(1))
	checkFill(t, evs, SegmentBytes, 512, true)
	if b, err := os.ReadFile(filepath.Join(dir, segName(1))); err != nil || int64(len(b)) != SegmentBytes || !isZero(b) {
		t.Fatalf("the first segment is not zeros: %v", err)
	}
	if st.WAL.Full() {
		t.Fatal("the log is full")
	}
}

// waitingForPreallocation counts the goroutines that wait for the preallocation in progress: they are in preallocate and
// not in the zero-fill.
func waitingForPreallocation() int {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	n := 0
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "(*WAL).preallocate") && !strings.Contains(g, "zeroFill") {
			n++
		}
	}
	return n
}

// TestNoSecondPreallocationWhileOneIsFilling: the writer asks for the next segment after every batch that finds the
// segment a quarter full and none next; while a zero-fill is in progress it must not, or every batch of those seconds
// would leave a goroutine waiting for it. Only the one fill is started, and the log is marked as filling.
func TestNoSecondPreallocationWhileOneIsFilling(t *testing.T) {
	z := newZeroTrace()
	z.stepNext()
	useZeroKnobs(t, 512, 64<<20)
	slowRetry(t)
	useZeroTrace(t, z)
	st, eng := openWith(t, t.TempDir(), Hooks{})
	waitFor(t, "the zero-fill to start", 5*time.Second, func() bool { return z.count("wal-next.tmp") > 0 })
	if !filling(st.WAL) {
		t.Fatal("the log does not know that it is preallocating a segment")
	}
	before := waitingForPreallocation()
	var last uint64
	for i := 0; i < 20; i++ { // 70 bytes each, one batch each: the segment is a quarter full after the 8th
		last = mustPut(t, eng, st, "k", 0)
	}
	st.WAL.mu.Lock()
	off := st.WAL.segOff
	st.WAL.mu.Unlock()
	if off <= SegmentBytes/4 || off >= SegmentBytes {
		t.Fatalf("the segment is %d of %d bytes full: not a test of the quarter mark", off, SegmentBytes)
	}
	if after := waitingForPreallocation(); after > before {
		t.Fatalf("%d goroutines wait for the preallocation in progress, %d before the batches: the writer asked for a segment after every batch", after, before)
	}
	if n := len(z.fills()); n != 1 {
		t.Fatalf("%d fills started, want 1", n)
	}
	z.grant(4)
	waitFor(t, "the next segment", 5*time.Second, func() bool { return nextSegment(st.WAL) })
	if filling(st.WAL) {
		t.Fatal("the log still thinks it is preallocating a segment, which is next")
	}
	mustBeDurable(t, st.WAL, last, "the last write")
}

// queueByHand queues a record of the size of `big` as Append would if the writer could place it: the log admits a record
// only into a segment that exists, so a test that wants the writer to need a segment that does not queues it itself.
func queueByHand(w *WAL, key string) uint64 {
	m := engine.Mutation{Kind: engine.MutPut, Key: key, Value: bytes.Repeat([]byte(key[:1]), big), Version: 1}
	size := int64(recordSize(&m)) + headerBytes + trailerBytes
	w.mu.Lock()
	defer w.mu.Unlock()
	lsn := w.nextLSN
	w.nextLSN++
	w.queue = append(w.queue, pending{lsn: lsn, res: size, m: m})
	w.reserved += size
	w.appended.Store(lsn)
	w.cond.Signal()
	return lsn
}

func hurried(w *WAL) bool { return w.hurry.Load() }

func waiting(w *WAL) int { w.mu.Lock(); defer w.mu.Unlock(); return w.waiters }

// TestWriterThatMustRotateHurriesTheFill: the writer holds a record that does not fit and the next segment is being
// zero-filled, slowly (one chunk per token). It does not wait for the 4 chunks: it sets the hurry, the fill ends after the
// chunk under way (2 writes, then the Sync), the rotation goes on, the record is durable, and the hurry is off again for
// the segment after.
func TestWriterThatMustRotateHurriesTheFill(t *testing.T) {
	z := newZeroTrace()
	z.stepNext()
	z.grant(1)
	useZeroKnobs(t, 512, 64<<20)
	slowRetry(t)
	useZeroTrace(t, z)
	st, eng := openWith(t, t.TempDir(), Hooks{})
	w := st.WAL
	waitFor(t, "the fill to be held at its second chunk", 5*time.Second, func() bool { return z.count("wal-next.tmp") == 3 })
	if hurried(w) {
		t.Fatal("hurry before anybody needs the segment")
	}
	a := putN(eng, "a", big)
	mustBeDurable(t, w, a.lsn, "PUT a")
	lsn := queueByHand(w, "b")
	waitFor(t, "the writer to set the hurry", 5*time.Second, func() bool { return hurried(w) })
	if nextSegment(w) || segmentCount(w) != 1 {
		t.Fatal("the writer moved on before the fill ended")
	}
	z.grant(1) // the chunk under way
	mustBeDurable(t, w, lsn, "the record that needed the next segment")
	if n := segmentCount(w); n != 2 {
		t.Fatalf("%d segments, want 2", n)
	}
	fills := z.fills()
	if writes := checkFill(t, fills[0], SegmentBytes, 512, false); len(writes) != 2 || fills[0][len(fills[0])-1].kind != "sync" {
		t.Fatalf("the hurried fill: %d writes %v, want 2 and the Sync", len(writes), fills[0])
	}
	if hurried(w) {
		t.Fatal("the hurry is still on after the rotation, with nobody waiting")
	}
}

// TestAppendThatWaitsForRoomHurriesTheFill: an Append that finds no room, with the next segment being zero-filled and
// held at its first chunk, sets the hurry (and is counted as waiting); the fill ends after that chunk, the write is
// admitted and durable without the other three chunks. The segment after is zero-filled completely: the rotation put the
// hurry off, nobody waits.
func TestAppendThatWaitsForRoomHurriesTheFill(t *testing.T) {
	z := newZeroTrace()
	z.stepNext()
	useZeroKnobs(t, 512, 64<<20)
	slowRetry(t)
	useZeroTrace(t, z)
	dir := t.TempDir()
	st, eng := openWith(t, dir, Hooks{})
	w := st.WAL
	waitFor(t, "the fill to be held at its first chunk", 5*time.Second, func() bool { return z.count("wal-next.tmp") == 1 })
	a := putN(eng, "a", big)
	mustBeDurable(t, w, a.lsn, "PUT a")
	if hurried(w) {
		t.Fatal("hurry while every write has room")
	}
	bDone := putAsync(eng, "b", big)
	waitFor(t, "the write to wait and set the hurry", 5*time.Second, func() bool { return hurried(w) && waiting(w) == 1 })
	select {
	case r := <-bDone:
		t.Fatalf("PUT b was answered (%d) before the fill ended", r.res)
	case <-time.After(50 * time.Millisecond):
	}
	z.grant(1)
	select {
	case r := <-bDone:
		if r.res != engine.OK {
			t.Fatalf("PUT b: result %d", r.res)
		}
		mustBeDurable(t, w, r.lsn, "PUT b")
	case <-time.After(5 * time.Second):
		t.Fatal("PUT b still waits though the fill was hurried")
	}
	waitFor(t, "the log to move into the second segment", 5*time.Second, func() bool { return segmentCount(w) == 2 })
	if writes := checkFill(t, z.fills()[0], SegmentBytes, 512, false); len(writes) != 1 {
		t.Fatalf("the hurried fill wrote %d chunks, want 1", len(writes))
	}
	// Nobody waits now: the fill of the third segment is not hurried.
	if hurried(w) {
		t.Fatal("the hurry is still on after the rotation, with nobody waiting")
	}
	z.grant(4)
	waitFor(t, "the third segment", 5*time.Second, func() bool { return nextSegment(w) })
	fills := z.fills()
	if len(fills) != 2 {
		t.Fatalf("%d fills, want 2", len(fills))
	}
	checkFill(t, fills[1], SegmentBytes, 512, true)
	closeStore(st)
	for _, name := range []string{"wal-next.tmp"} {
		if b, err := os.ReadFile(filepath.Join(dir, name)); err != nil || !isZero(b) {
			t.Fatalf("%s is not zeros: %v", name, err)
		}
	}
}

// TestHurryStaysOnWhileAWriteStillWaits: a write waits for room behind a fill held at its first chunk. The fill is
// hurried and ends; the write is admitted into the segment, a second one (the engine lock lets one wait at a time) finds
// no room for it there and waits for the segment after. The writer is held until that second write waits, so that the
// rotation finds it waiting: the hurry stays on, the fill of the segment after ends at once, without a chunk (no token is
// given to it), and the second write is not made to wait for it.
func TestHurryStaysOnWhileAWriteStillWaits(t *testing.T) {
	z := newZeroTrace()
	z.stepNext()
	useZeroKnobs(t, 512, 64<<20)
	slowRetry(t)
	var cur atomic.Pointer[WAL]
	var held atomic.Bool
	oldSync := syncFile
	syncFile = func(f *os.File) error { // the rotation syncs the old segment before it takes the next one
		if held.CompareAndSwap(false, true) {
			for end := time.Now().Add(5 * time.Second); waiting(cur.Load()) != 1 && time.Now().Before(end); {
				time.Sleep(100 * time.Microsecond)
			}
		}
		return f.Sync()
	}
	t.Cleanup(func() { syncFile = oldSync })
	useZeroTrace(t, z)
	// The write waiting for room asks for the hurry itself whenever it is woken and finds none, so the hurry that the
	// rotation leaves must be seen by the fill before that: the writer is held after it has made the batch of the
	// admitted write durable (the wake-up of the other follows) until the fill of the third segment has begun or ended.
	var fsyncs atomic.Int32
	hooks := Hooks{ObserveFsync: func(time.Duration) {
		if fsyncs.Add(1) == 2 {
			for end := time.Now().Add(5 * time.Second); len(z.fills()) < 2 && time.Now().Before(end); {
				time.Sleep(100 * time.Microsecond)
			}
		}
	}}
	st, eng := openWith(t, t.TempDir(), hooks)
	w := st.WAL
	cur.Store(w)
	waitFor(t, "the fill to be held at its first chunk", 5*time.Second, func() bool { return z.count("wal-next.tmp") == 1 })
	a := putN(eng, "a", big)
	mustBeDurable(t, w, a.lsn, "PUT a")
	bDone := putAsync(eng, "b", big)
	waitFor(t, "the write to wait", 5*time.Second, func() bool { return waiting(w) == 1 })
	cDone := putAsync(eng, "c", big) // waits for the engine lock until b is admitted
	z.grant(1)                       // the chunk under way; the second fill gets no token, and needs none
	for i, ch := range []<-chan putResult{bDone, cDone} {
		select {
		case r := <-ch:
			if r.res != engine.OK {
				t.Fatalf("write %d: result %d", i, r.res)
			}
			mustBeDurable(t, w, r.lsn, fmt.Sprintf("write %d", i))
		case <-time.After(5 * time.Second):
			t.Fatalf("write %d still waits: the second fill was not hurried", i)
		}
	}
	if n := segmentCount(w); n != 3 {
		t.Fatalf("%d segments, want 3", n)
	}
	fills := z.fills()
	if len(fills) < 2 {
		t.Fatalf("%d fills, want 2 or more", len(fills))
	}
	if writes := checkFill(t, fills[0], SegmentBytes, 512, false); len(writes) != 1 {
		t.Fatalf("first fill: %d chunks, want 1", len(writes))
	}
	if writes := checkFill(t, fills[1], SegmentBytes, 512, false); len(writes) != 0 || len(fills[1]) != 1 {
		t.Fatalf("second fill (the hurry stayed on, a write waited): %v, want the Sync alone", fills[1])
	}
}

// TestCloseStopsAFillUnderWay: Close sets the hurry, so a fill held at its second chunk ends with that chunk (2 writes of
// the 4, then the Sync) and releases preallocMu, instead of going on for all of them.
func TestCloseStopsAFillUnderWay(t *testing.T) {
	z := newZeroTrace()
	z.stepNext()
	z.grant(1)
	useZeroKnobs(t, 512, 64<<20)
	slowRetry(t)
	useZeroTrace(t, z)
	st, _ := openWith(t, t.TempDir(), Hooks{})
	waitFor(t, "the fill to be held at its second chunk", 5*time.Second, func() bool { return z.count("wal-next.tmp") == 3 })
	st.Close()
	if !hurried(st.WAL) {
		t.Fatal("Close did not set the hurry")
	}
	z.grant(1)
	done := make(chan struct{})
	go func() { quiesce(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the fill goes on after Close")
	}
	fills := z.fills()
	if len(fills) != 1 || writesOf(fills[0]) != 2 || fills[0][len(fills[0])-1].kind != "sync" {
		t.Fatalf("fills %v, want one of 2 writes and the Sync", fills)
	}
}

// fillWorkload puts n records of 300 bytes (5 to a segment), key k<i>, and returns when all are durable. With
// waitForNext it waits for the next segment before each, so that nobody ever waits and the fills run to their end.
func fillWorkload(t *testing.T, st *Store, eng *engine.Engine, n int, waitForNext bool) {
	t.Helper()
	for i := 0; i < n; i++ {
		if waitForNext {
			waitFor(t, "the next segment", 5*time.Second, func() bool { return nextSegment(st.WAL) })
		}
		var r putResult
		waitFor(t, "a PUT to be accepted", 10*time.Second, func() bool {
			r = putN(eng, fmt.Sprintf("k%d", i), 300)
			return r.res == engine.OK
		})
		mustBeDurable(t, st.WAL, r.lsn, fmt.Sprintf("PUT k%d", i))
	}
}

// checkRecovered closes the store, checks what the segments hold and recovers the directory: every record is back, and
// everything after the last batch of a segment reads as zeros (the end of the log), whatever the fill did to it.
func checkRecovered(t *testing.T, dir string, st *Store, n int) {
	t.Helper()
	closeStore(st)
	im := mustRead(t, dir)
	batches := parseBatches(t, im)
	if len(batches) == 0 || len(im.names("wal-")) < 4 {
		t.Fatalf("%d batches in %d segments: too few rotations", len(batches), len(im.names("wal-")))
	}
	end := map[string]int64{}
	for _, b := range batches {
		end[b.seg] = b.end
	}
	for _, name := range im.names("wal-") {
		if int64(len(im[name])) != SegmentBytes || !isZero(im[name][end[name]:]) {
			t.Fatalf("%s: not %d bytes, or not zeros after its last batch (offset %d)", name, SegmentBytes, end[name])
		}
	}
	st2, eng2, err := openStore(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStore(st2)
	for i := 0; i < n; i++ {
		if _, v, res, _ := eng2.Get([]byte(fmt.Sprintf("k%d", i))); res != engine.OK || !bytes.Equal(v, bytes.Repeat([]byte("k"), 300)) {
			t.Fatalf("after a restart GET k%d: result %d, %d bytes", i, res, len(v))
		}
	}
}

// TestSegmentsRotatedIntoAreFullyZeroFilled: with nobody waiting for a segment, every segment the log rotates into was
// zero-filled completely (all 8 chunks, in order, synced) before it was used, and the data written across the rotations
// is recovered after a reopen.
func TestSegmentsRotatedIntoAreFullyZeroFilled(t *testing.T) {
	z := newZeroTrace()
	useZeroKnobs(t, 256, 1<<40)
	slowRetry(t)
	useZeroTrace(t, z)
	dir := t.TempDir()
	st, eng := openWith(t, dir, Hooks{})
	fillWorkload(t, st, eng, 40, true)
	closeStore(st)
	fills := z.fills() // (before the reopen: that one has fills of its own)
	if len(fills) < 4 {
		t.Fatalf("%d fills: too few rotations", len(fills))
	}
	for i, f := range fills {
		if i == len(fills)-1 {
			continue // ended early by Close
		}
		checkFill(t, f, SegmentBytes, 256, true)
	}
	checkRecovered(t, dir, st, 40)
}

// TestSegmentsRotatedIntoAreZeroUpToAChunkBoundaryWhenHurried: a fill that is held back after its first chunk until the log
// hurries it, so every segment is entered with only a prefix of whole chunks zero-filled, (2 of 8 chunks, or none when the
// hurry carried over) and the rest left to the volume: each fill tiles a prefix from 0 in whole chunks, ends with the Sync and is
// never complete. The log runs on regardless, and its data is recovered after a reopen.
func TestSegmentsRotatedIntoAreZeroUpToAChunkBoundaryWhenHurried(t *testing.T) {
	z := newZeroTrace()
	var cur atomic.Pointer[WAL]
	z.hook = func(ev zeroEvent, f *os.File) error {
		if ev.file == "wal-next.tmp" && ev.kind == "write" && ev.off >= 256 {
			for w := cur.Load(); w == nil || !w.hurry.Load(); w = cur.Load() {
				time.Sleep(50 * time.Microsecond)
			}
		}
		return nil
	}
	useZeroKnobs(t, 256, 1<<40)
	slowRetry(t)
	useZeroTrace(t, z)
	dir := t.TempDir()
	st, eng := openWith(t, dir, Hooks{})
	cur.Store(st.WAL)
	fillWorkload(t, st, eng, 40, false)
	checkFills := func() {
		fills := z.fills()
		if len(fills) < 4 {
			t.Fatalf("%d fills: too few rotations", len(fills))
		}
		partial := 0
		for _, f := range fills {
			if f[len(f)-1].kind != "sync" {
				continue
			}
			writes := checkFill(t, f, SegmentBytes, 256, false)
			if len(writes) >= 8 {
				t.Fatalf("a fill that was hurried wrote all %d chunks", len(writes))
			}
			if len(writes) > 0 {
				partial++
			}
		}
		if partial == 0 {
			t.Fatal("no fill wrote a prefix: the test did not hurry anything")
		}
	}
	closeStore(st)
	checkFills() // (before the reopen: that one has fills of its own)
	checkRecovered(t, dir, st, 40)
}

// mustPut does a PUT and waits until it is durable; it returns its LSN.
func mustPut(t testing.TB, eng *engine.Engine, st *Store, key string, n int) uint64 {
	t.Helper()
	r := putN(eng, key, n)
	if r.res != engine.OK {
		t.Fatalf("PUT %s: result %d", key, r.res)
	}
	mustBeDurable(t, st.WAL, r.lsn, "PUT "+key)
	return r.lsn
}

func (z *zeroTrace) sleepCount() int { z.mu.Lock(); defer z.mu.Unlock(); return len(z.sleeps) }

// TestZeroFillWaitsWhilePaused: while pause is true the fill writes nothing and waits in sleeps of zeroStep, before every
// chunk, not just the first; it goes on the moment pause is false. Here it is paused for 5 sleeps before the first chunk
// and for 3 more before the third.
func TestZeroFillWaitsWhilePaused(t *testing.T) {
	t0 := time.Unix(1000, 0)
	z := newZeroTrace().fakeClock(t0)
	useZeroTrace(t, z)
	useZeroKnobs(t, 512, 1<<40)
	f := dirtyFile(t, 2048)
	name := filepath.Base(f.Name())
	pause := func() bool {
		w, s := writesOf(z.of(name)), z.sleepCount()
		return (w == 0 && s < 5) || (w == 2 && s < 8)
	}
	if err := zeroFill(f, 2048, nil, pause); err != nil {
		t.Fatal(err)
	}
	writes := checkFill(t, z.of(name), 2048, 512, true)
	for i, w := range writes {
		var at time.Duration
		switch i {
		case 0, 1:
			at = 5 * zeroStep
		default:
			at = 8 * zeroStep
		}
		if got := w.at.Sub(t0); got != at {
			t.Fatalf("write %d starts at +%v, want +%v", i, got, at)
		}
	}
	for _, d := range z.sleeps {
		if d != zeroStep {
			t.Fatalf("sleeps %v: want slices of %v", z.sleeps, zeroStep)
		}
	}
	if b := readAll(t, f); !isZero(b) {
		t.Fatal("the file is not zeros")
	}
}

// TestZeroFillStopEndsAPause: a stop during a pause ends the fill within a slice: nothing is written, one Sync, nil error,
// the file as it was; it does not wait for the pause to end (which here it never does).
func TestZeroFillStopEndsAPause(t *testing.T) {
	z := newZeroTrace().fakeClock(time.Unix(1000, 0))
	useZeroTrace(t, z)
	useZeroKnobs(t, 512, 1<<40)
	f := dirtyFile(t, 2048)
	var stopped atomic.Bool
	z.onSleep = func() {
		if z.sleepCount() == 2 {
			stopped.Store(true)
		}
	}
	done := make(chan error, 1)
	go func() { done <- zeroFill(f, 2048, stopped.Load, func() bool { return true }) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a stop does not end the pause")
	}
	evs := z.of(filepath.Base(f.Name()))
	if len(evs) != 1 || evs[0].kind != "sync" {
		t.Fatalf("events %v, want the Sync alone", evs)
	}
	if n := z.sleepCount(); n != 3 {
		t.Fatalf("%d sleeps, want 3: the stop is seen within one slice", n)
	}
	if b := readAll(t, f); !bytes.Equal(b, bytes.Repeat([]byte{0xAA}, 2048)) {
		t.Fatal("the file was touched")
	}
}

// TestZeroFillStopIsSeenDuringTheRateWait: the wait for the rate (here 10 s) is slept in slices of at most zeroStep and a
// stop is seen at the next one: on the fake clock the fill is over 2 ms after the stop, with one write done, and on the
// real clock it returns in a fraction of a second.
func TestZeroFillStopIsSeenDuringTheRateWait(t *testing.T) {
	t.Run("fake clock", func(t *testing.T) {
		t0 := time.Unix(1000, 0)
		z := newZeroTrace().fakeClock(t0)
		useZeroTrace(t, z)
		useZeroKnobs(t, 512, 51) // 512 bytes take 10 s
		f := dirtyFile(t, 2048)
		var stopped atomic.Bool
		z.onSleep = func() {
			if z.sleepCount() == 4 {
				stopped.Store(true)
			}
		}
		if err := zeroFill(f, 2048, stopped.Load, nil); err != nil {
			t.Fatal(err)
		}
		if n := writesOf(z.of(filepath.Base(f.Name()))); n != 1 {
			t.Fatalf("%d writes, want 1", n)
		}
		if n, now := z.sleepCount(), z.now().Sub(t0); n != 5 || now != 5*zeroStep {
			t.Fatalf("%d sleeps, the clock at +%v: want 5 slices, the stop seen at the next", n, now)
		}
	})
	t.Run("real clock", func(t *testing.T) {
		useZeroKnobs(t, 512, 51)
		f := dirtyFile(t, 2048)
		var stopped atomic.Bool
		time.AfterFunc(30*time.Millisecond, func() { stopped.Store(true) })
		t0 := time.Now()
		if err := zeroFill(f, 2048, stopped.Load, nil); err != nil {
			t.Fatal(err)
		}
		if took := time.Since(t0); took > 2*time.Second {
			t.Fatalf("took %v to see a stop during a 10 s wait", took)
		}
	})
}

// TestSnapshotInProgressDelaysTheFill: while a snapshot is being written (WAL.snapping) the fill of the next segment writes
// no further chunk, and goes on when the snapshot is done. Here the fill is held at its first chunk, the snapshot starts,
// the chunk goes, and then nothing more is written for as long as the snapshot lasts.
func TestSnapshotInProgressDelaysTheFill(t *testing.T) {
	z := newZeroTrace()
	z.stepNext()
	useZeroKnobs(t, 512, 64<<20)
	slowRetry(t)
	useZeroTrace(t, z)
	st, _ := openWith(t, t.TempDir(), Hooks{})
	w := st.WAL
	waitFor(t, "the fill to be held at its first chunk", 5*time.Second, func() bool { return z.count("wal-next.tmp") == 1 })
	w.snapping.Store(true)
	z.grant(1)
	waitFor(t, "the first chunk", 5*time.Second, func() bool { return z.count("wal-next.tmp") == 2 }) // its write, its fdatasync
	z.grant(3)                                                                                        // (tokens are there for the rest)
	time.Sleep(50 * time.Millisecond)
	if n := z.count("wal-next.tmp"); n != 2 || nextSegment(w) || !filling(w) {
		t.Fatalf("%d events, next segment %v, filling %v: the fill went on during the snapshot", n, nextSegment(w), filling(w))
	}
	w.snapping.Store(false)
	waitFor(t, "the next segment", 5*time.Second, func() bool { return nextSegment(w) })
	checkFill(t, z.fills()[0], SegmentBytes, 512, true)
}

// TestHurryOverridesASnapshot: the fill is paused by a snapshot that never ends; a write that finds no room hurries it, and
// the fill ends (only the chunk done, then the Sync) though the snapshot goes on: the write gets its room.
func TestHurryOverridesASnapshot(t *testing.T) {
	z := newZeroTrace()
	z.stepNext()
	useZeroKnobs(t, 512, 64<<20)
	slowRetry(t)
	useZeroTrace(t, z)
	st, eng := openWith(t, t.TempDir(), Hooks{})
	w := st.WAL
	waitFor(t, "the fill to be held at its first chunk", 5*time.Second, func() bool { return z.count("wal-next.tmp") == 1 })
	w.snapping.Store(true)
	t.Cleanup(func() { w.snapping.Store(false) })
	z.grant(1)
	waitFor(t, "the first chunk", 5*time.Second, func() bool { return z.count("wal-next.tmp") == 2 })
	a := putN(eng, "a", big)
	mustBeDurable(t, w, a.lsn, "PUT a")
	if nextSegment(w) {
		t.Fatal("the fill ended during the snapshot with nobody waiting")
	}
	bDone := putAsync(eng, "b", big)
	select {
	case r := <-bDone:
		if r.res != engine.OK {
			t.Fatalf("PUT b: result %d", r.res)
		}
		mustBeDurable(t, w, r.lsn, "PUT b")
	case <-time.After(5 * time.Second):
		t.Fatal("PUT b waits for a fill that a snapshot holds back: the hurry does not override it")
	}
	if !w.snapping.Load() {
		t.Fatal("test error: the snapshot ended")
	}
	fill := z.fills()[0]
	if writes := checkFill(t, fill, SegmentBytes, 512, false); len(writes) != 1 {
		t.Fatalf("%d chunks written, want the 1 before the hurry", len(writes))
	}
}

// TestSnapshotSetsAndClearsSnapping: Store.Snapshot marks the log as snapshotting while it writes and not after, on success.
func TestSnapshotSetsAndClearsSnapping(t *testing.T) {
	st, eng := openWith(t, t.TempDir(), Hooks{})
	mustPut(t, eng, st, "a", 10)
	if st.WAL.snapping.Load() {
		t.Fatal("snapping before a snapshot")
	}
	if _, err := st.Snapshot(); err != nil {
		t.Fatal(err)
	}
	if st.WAL.snapping.Load() {
		t.Fatal("snapping after the snapshot")
	}
}
