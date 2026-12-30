// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package persist

// Admission control of the write-ahead log (REQ-F1-RES-001, REQ-F1-DUR-003).
//
// Append admits a write only into space the log has reserved already (preallocated segments), so that an admitted
// write can be made durable even when the volume is full. These tests hold the log to that:
//
//   - a write that finds no room is not refused while the volume still has some: a segment that is only being
//     preallocated (slowly) makes writes wait, it does not make them NO_SPACE;
//   - a write that cannot be placed because the volume refused a segment is answered NO_SPACE, without effect, and
//     every write admitted before is made durable (the writer never waits for a segment it is not given, for a record
//     it has admitted);
//   - when the volume has room again, writes resume without a restart.
//
// The volume is simulated by replacing fallocate (a segment is a preallocated file): it takes a number of segments
// and then fails with ENOSPC, and a test can hold a preallocation back to make it slow. Segments are SegmentBytes
// = 2 KiB (TestMain).

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"kvref/internal/engine"
)

// volume stands in for the data volume: it has room for `segments` more preallocated segments, then refuses with
// ENOSPC. holdBack makes the preallocations that start from then on wait for release.
type volume struct {
	mu       sync.Mutex
	segments int
	hold     chan struct{}
	started  chan struct{} // a value for each preallocation that starts (the sender does not wait)
	signals  int           // the next calls fail with EINTR, as a filesystem that sees a signal while it allocates
}

func newVolume(segments int) *volume {
	return &volume{segments: segments, started: make(chan struct{}, 1024)}
}

func (v *volume) fallocate(fd int, mode uint32, off, length int64) error {
	v.mu.Lock()
	hold := v.hold
	v.mu.Unlock()
	select {
	case v.started <- struct{}{}:
	default:
	}
	if hold != nil {
		<-hold
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.signals > 0 {
		v.signals--
		return syscall.EINTR
	}
	if v.segments == 0 {
		return syscall.ENOSPC
	}
	v.segments--
	return fallocateAgain(fd, mode, off, length)
}

func (v *volume) holdBack() {
	v.mu.Lock()
	if v.hold == nil {
		v.hold = make(chan struct{})
	}
	v.mu.Unlock()
}

func (v *volume) release() {
	v.mu.Lock()
	if v.hold != nil {
		close(v.hold)
		v.hold = nil
	}
	v.mu.Unlock()
}

func (v *volume) left() int { v.mu.Lock(); defer v.mu.Unlock(); return v.segments }

func (v *volume) grow(n int) { v.mu.Lock(); v.segments += n; v.mu.Unlock() }

// useVolume makes v the volume of the stores the test opens.
func useVolume(t testing.TB, v *volume) {
	t.Helper()
	preallocMu.Lock() // waits for a preallocation in progress
	old := fallocate
	fallocate = v.fallocate
	preallocMu.Unlock()
	t.Cleanup(func() {
		v.release() // a preallocation held back would keep preallocMu for ever
		preallocMu.Lock()
		fallocate = old
		preallocMu.Unlock()
	})
}

// fastRetry makes the stores opened from now on try again to preallocate every 10 ms instead of every 200 ms.
func fastRetry(t testing.TB) {
	t.Helper()
	old := retryEvery
	retryEvery = 10 * time.Millisecond
	t.Cleanup(func() { retryEvery = old })
}

// openWith opens a store on dir with the engine logging to it; it is closed when the test ends.
func openWith(t testing.TB, dir string, hooks Hooks) (*Store, *engine.Engine) {
	t.Helper()
	if hooks.Fatal == nil {
		hooks.Fatal = failOnFatal
	}
	eng := engine.New(1 << 30)
	eng.OwnValues() // as the server does
	st, err := Open(dir, true, eng, hooks)
	if err != nil {
		t.Fatal(err)
	}
	eng.SetLog(st.Append)
	t.Cleanup(st.Close)
	return st, eng
}

func waitFor(t testing.TB, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(timeout); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("%s: not after %v", what, timeout)
		}
	}
}

// nextSegment reports whether the log has preallocated its next segment.
func nextSegment(w *WAL) bool { w.mu.Lock(); defer w.mu.Unlock(); return w.next != nil }

func segmentCount(w *WAL) int { w.mu.Lock(); defer w.mu.Unlock(); return len(w.segments) }

// full reports whether the volume has refused the log its next segment.
func full(w *WAL) bool { w.mu.Lock(); defer w.mu.Unlock(); return w.full }

// mustBeDurable fails the test if the record with this LSN is not durable within 3 s: the writer is stuck.
func mustBeDurable(t testing.TB, w *WAL, lsn uint64, what string) {
	t.Helper()
	done := make(chan struct{})
	go func() { w.WaitDurable(lsn); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("%s (LSN %d) was admitted, and is not durable 3 s later: the writer waits for a segment it is not given", what, lsn)
	}
}

type putResult struct {
	res engine.Result
	lsn uint64
}

// putN does a PUT of n bytes of value, filled with the first byte of the key.
func putN(eng *engine.Engine, key string, n int) putResult {
	_, res, lsn := eng.Put([]byte(key), bytes.Repeat([]byte(key[:1]), n), false, 0, 0)
	return putResult{res, lsn}
}

// putAsync does the same in the background.
func putAsync(eng *engine.Engine, key string, n int) <-chan putResult {
	ch := make(chan putResult, 1)
	go func() { ch <- putN(eng, key, n) }()
	return ch
}

// big is a value that makes a record of 1264 bytes under a one-byte key: 1300 with the batch around it, which is
// not much less than a segment.
const big = 1230

// TestAdmissionCountsTheTailARotationWastes: the writer moves to the next segment when the record at the head of
// its queue does not fit in what is left of the current one, and that tail is lost. Records admitted as if the tail
// and the next segment were one pool of space can find the next segment too small. Here three records of 1300 bytes
// are queued with 2048-byte segments, the first filling most of the first segment; the volume has room for the next
// segment and for no other. The third record cannot be placed: it must be refused (NO_SPACE, no effect). Admitted,
// it would be neither answered nor made durable.
func TestAdmissionCountsTheTailARotationWastes(t *testing.T) {
	vol := newVolume(1)
	useVolume(t, vol)
	fastRetry(t)
	dir := t.TempDir()
	// Holds the writer after its first batch is written and before it accounts for it: the queue builds up behind
	// it, as a burst of writes builds it up while a batch is synced.
	gate, inFsync := make(chan struct{}), make(chan struct{})
	var once sync.Once
	st, eng := openWith(t, dir, Hooks{ObserveFsync: func(time.Duration) { once.Do(func() { close(inFsync); <-gate }) }})
	waitFor(t, "the next segment", 5*time.Second, func() bool { return nextSegment(st.WAL) })

	a := putN(eng, "a", big)
	<-inFsync
	b := putN(eng, "b", big) // goes to the next segment
	if a.res != engine.OK || b.res != engine.OK {
		t.Fatalf("PUT a: result %d, PUT b: result %d, want %d", a.res, b.res, engine.OK)
	}
	cDone := putAsync(eng, "c", big)
	var c *putResult
	select {
	case r := <-cDone: // the log admitted it at once
		c = &r
	case <-time.After(300 * time.Millisecond): // it waits to learn what the next segment holds
	}
	close(gate)
	if c == nil {
		select {
		case r := <-cDone:
			c = &r
		case <-time.After(5 * time.Second):
			t.Fatal("PUT c was neither answered nor refused 5 s after the writer went on")
		}
	}
	mustBeDurable(t, st.WAL, a.lsn, "PUT a")
	mustBeDurable(t, st.WAL, b.lsn, "PUT b")
	switch c.res {
	case engine.OK:
		mustBeDurable(t, st.WAL, c.lsn, "PUT c")
	case engine.NoSpace:
		if _, _, res, _ := eng.Get([]byte("c")); res != engine.NotFound {
			t.Fatalf("a refused PUT left a trace: GET c is %d", res)
		}
	default:
		t.Fatalf("PUT c: result %d, want OK or NoSpace", c.res)
	}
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
}

// TestRecordsAfterARotationFitTheNewSegment: a rotation on a full volume leaves the log with the records queued for
// the segment it moved to and no further segment. A record that fits behind them in that segment is admitted though
// they are not written yet; it is not NO_SPACE just because the volume has refused the segment after it.
func TestRecordsAfterARotationFitTheNewSegment(t *testing.T) {
	vol := newVolume(1)
	useVolume(t, vol)
	fastRetry(t)
	gates := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	inFsync := make(chan int, 8)
	var count atomic.Int32
	st, eng := openWith(t, t.TempDir(), Hooks{ObserveFsync: func(time.Duration) {
		k := int(count.Add(1))
		inFsync <- k
		if k <= len(gates) {
			<-gates[k-1]
		}
	}})
	waitFor(t, "the next segment", 5*time.Second, func() bool { return nextSegment(st.WAL) })
	a := putN(eng, "a", big)
	<-inFsync                // the writer holds A's batch, written
	b := putN(eng, "b", big) // goes to the next segment, with c
	c := putN(eng, "c", 230)
	if a.res != engine.OK || b.res != engine.OK || c.res != engine.OK {
		t.Fatalf("PUT a, b, c: results %d, %d, %d", a.res, b.res, c.res)
	}
	close(gates[0])
	<-inFsync // the writer rotated and holds the batch of b and c, written
	waitFor(t, "the volume's refusal of the segment after the next", 5*time.Second, func() bool { return full(st.WAL) })
	// b and c are queued for the segment the log is in: 1600 of its 2048 bytes. d takes 200 more.
	select {
	case d := <-putAsync(eng, "d", 130):
		if d.res != engine.OK {
			t.Fatalf("PUT d, which fits behind the records queued in the segment: result %d, want %d", d.res, engine.OK)
		}
		close(gates[1])
		mustBeDurable(t, st.WAL, d.lsn, "PUT d")
	case <-time.After(2 * time.Second):
		t.Fatal("PUT d, which fits behind the records queued in the segment, waits")
	}
	mustBeDurable(t, st.WAL, c.lsn, "PUT c")
}

// TestAppendWaitsForAPendingPreallocation: the log has used up the segment it has and the next one is being
// preallocated, slowly. The volume has room, so the write is not refused: it waits for the segment. Reads do not.
func TestAppendWaitsForAPendingPreallocation(t *testing.T) {
	vol := newVolume(100)
	vol.holdBack() // Open asks for the next segment at once, and the volume is slow to give it
	useVolume(t, vol)
	fastRetry(t)
	st, eng := openWith(t, t.TempDir(), Hooks{})
	<-vol.started
	a := putN(eng, "a", big) // fits in the first segment
	if a.res != engine.OK {
		t.Fatalf("PUT a: result %d", a.res)
	}
	mustBeDurable(t, st.WAL, a.lsn, "PUT a")
	bDone := putAsync(eng, "b", big) // does not fit in what is left of it
	select {
	case r := <-bDone:
		t.Fatalf("PUT b was answered with result %d (NoSpace is %d) while the next segment was only being preallocated "+
			"and the volume had room for %d segments more", r.res, engine.NoSpace, vol.left())
	case <-time.After(300 * time.Millisecond):
	}
	read := make(chan engine.Result, 1)
	go func() { _, _, res, _ := eng.Get([]byte("a")); read <- res }()
	select {
	case res := <-read:
		if res != engine.OK {
			t.Fatalf("GET a: result %d", res)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("GET a waits for the segment that only PUT b needs")
	}
	vol.release()
	select {
	case r := <-bDone:
		if r.res != engine.OK {
			t.Fatalf("PUT b: result %d once the next segment was there, want %d", r.res, engine.OK)
		}
		mustBeDurable(t, st.WAL, r.lsn, "PUT b")
	case <-time.After(5 * time.Second):
		t.Fatal("PUT b still waits 5 s after the next segment was preallocated")
	}
	if n := segmentCount(st.WAL); n != 2 {
		t.Fatalf("%d segments, want 2: the log went on in the preallocated one", n)
	}
}

// TestARecordThatFitsNoSegmentIsRefused: a record larger than a segment can never be placed; it is refused at once,
// not made to wait for room that no segment will give.
func TestARecordThatFitsNoSegmentIsRefused(t *testing.T) {
	vol := newVolume(100)
	useVolume(t, vol)
	st, eng := openWith(t, t.TempDir(), Hooks{})
	waitFor(t, "the next segment", 5*time.Second, func() bool { return nextSegment(st.WAL) })
	select {
	case r := <-putAsync(eng, "a", int(2*SegmentBytes)):
		if r.res != engine.NoSpace {
			t.Fatalf("a record larger than a segment: result %d, want NoSpace", r.res)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a record larger than a segment waits for room")
	}
	if a := putN(eng, "b", 10); a.res != engine.OK { // and the log goes on
		t.Fatalf("PUT after it: result %d", a.res)
	}
}

// TestWaitingWriteIsAdmittedWhenBatchingMakesRoom: records are reserved as batches of their own, and a batch pays its
// header and trailer once, so the writer gives back what the records that share a batch saved. A write that waits
// because the reservations use up both segments is admitted when the writer has written the queue, though the
// writer never needs the next segment: it has to be woken then. Here 58 records of 34 bytes (70 with the batch
// around them) are reserved in two segments of 2048 bytes and the 59th waits; the writer puts all of them in one batch
// of 1974 bytes into the first segment.
func TestWaitingWriteIsAdmittedWhenBatchingMakesRoom(t *testing.T) {
	vol := newVolume(1)
	useVolume(t, vol)
	fastRetry(t)
	gate, inFsync := make(chan struct{}), make(chan struct{})
	var once sync.Once
	st, eng := openWith(t, t.TempDir(), Hooks{ObserveFsync: func(time.Duration) { once.Do(func() { close(inFsync); <-gate }) }})
	waitFor(t, "the next segment", 5*time.Second, func() bool { return nextSegment(st.WAL) })
	last := putN(eng, "k", 0)
	<-inFsync
	admitted := 1
	var waiting <-chan putResult
	for waiting == nil {
		ch := putAsync(eng, "k", 0)
		select {
		case r := <-ch:
			if r.res != engine.OK {
				t.Fatalf("record %d was refused (result %d) with room on the volume and a writer that is about to make room", admitted+1, r.res)
			}
			admitted++
			last = r
		case <-time.After(200 * time.Millisecond):
			waiting = ch
		}
		if admitted > 100 {
			t.Fatal("100 records admitted: the reservations never used up the segments")
		}
	}
	close(gate)
	select {
	case r := <-waiting:
		if r.res != engine.OK {
			t.Fatalf("the waiting record: result %d, want OK", r.res)
		}
		mustBeDurable(t, st.WAL, r.lsn, "the waiting record")
	case <-time.After(3 * time.Second):
		t.Fatal("a write waiting for room was not woken when the writer made room by writing the queue")
	}
	mustBeDurable(t, st.WAL, last.lsn, "the last record before it")
}

// TestCloseReleasesAWriteWaitingForRoom: a write that waits for a segment is refused when the log closes.
func TestCloseReleasesAWriteWaitingForRoom(t *testing.T) {
	vol := newVolume(100)
	vol.holdBack()
	useVolume(t, vol)
	st, eng := openWith(t, t.TempDir(), Hooks{})
	<-vol.started
	a := putN(eng, "a", big)
	if a.res != engine.OK {
		t.Fatalf("PUT a: result %d", a.res)
	}
	mustBeDurable(t, st.WAL, a.lsn, "PUT a")
	bDone := putAsync(eng, "b", big)
	select {
	case r := <-bDone:
		t.Fatalf("PUT b was answered with result %d while the next segment was being preallocated", r.res)
	case <-time.After(300 * time.Millisecond):
	}
	st.Close()
	select {
	case r := <-bDone:
		if r.res != engine.NoSpace {
			t.Fatalf("PUT b: result %d, want NoSpace", r.res)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not release the write waiting for room")
	}
	vol.release()
	quiesce()
}

// TestNoSpaceWhenTheVolumeRefuses: with the volume full, a write that does not fit in what the log has is answered
// NO_SPACE at once and has no effect, reads go on, and writes resume when the volume has room again.
func TestNoSpaceWhenTheVolumeRefuses(t *testing.T) {
	vol := newVolume(0) // refuses every segment
	useVolume(t, vol)
	fastRetry(t)
	st, eng := openWith(t, t.TempDir(), Hooks{})
	waitFor(t, "the log to learn that the volume is full", 5*time.Second, func() bool { return full(st.WAL) })
	a := putN(eng, "a", big)
	if a.res != engine.OK {
		t.Fatalf("PUT a: result %d", a.res)
	}
	mustBeDurable(t, st.WAL, a.lsn, "PUT a")
	for _, c := range []struct {
		key string
		n   int
	}{{"b", big}, {"c", int(3 * SegmentBytes)}} { // one that does not fit in what is left, one that fits in no segment
		select {
		case r := <-putAsync(eng, c.key, c.n):
			if r.res != engine.NoSpace {
				t.Fatalf("PUT %s on a full volume: result %d, want NoSpace", c.key, r.res)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("PUT %s on a full volume waited: it must be answered NO_SPACE", c.key)
		}
		if _, _, res, _ := eng.Get([]byte(c.key)); res != engine.NotFound {
			t.Fatalf("a refused PUT left a trace: GET %s is %d", c.key, res)
		}
	}
	if _, v, res, _ := eng.Get([]byte("a")); res != engine.OK || len(v) != big {
		t.Fatalf("GET a on a full volume: result %d, %d bytes", res, len(v))
	}
	vol.grow(10) // space is freed
	var b putResult
	waitFor(t, "writes to resume", 5*time.Second, func() bool { b = putN(eng, "b", big); return b.res == engine.OK })
	mustBeDurable(t, st.WAL, b.lsn, "PUT b")
	// Sustained writes, across the segments the volume gave: none is refused now that it has room.
	for i := 0; i < 4; i++ {
		r := putN(eng, fmt.Sprintf("after%d", i), big)
		if r.res != engine.OK {
			t.Fatalf("PUT after%d once the volume had room again: result %d", i, r.res)
		}
		mustBeDurable(t, st.WAL, r.lsn, fmt.Sprintf("PUT after%d", i))
	}
	// The volume's refusal is forgotten: a segment that is only late makes writes wait again, it does not refuse them.
	// The log has its next segment first (the one after the last rotation may still be on its way), or slow0 would
	// wait for it and never be answered.
	waitFor(t, "the next segment", 5*time.Second, func() bool { return nextSegment(st.WAL) })
	vol.holdBack()
	slow := putN(eng, "slow0", big) // the log moves into the segment it has; the next is slow
	if slow.res != engine.OK {
		t.Fatalf("PUT slow0: result %d", slow.res)
	}
	mustBeDurable(t, st.WAL, slow.lsn, "PUT slow0")
	waiting := putAsync(eng, "slow1", big)
	select {
	case r := <-waiting:
		t.Fatalf("PUT slow1 was answered with result %d while the next segment was being preallocated, after the volume had "+
			"refused one earlier and had room again", r.res)
	case <-time.After(300 * time.Millisecond):
	}
	vol.release()
	select {
	case r := <-waiting:
		if r.res != engine.OK {
			t.Fatalf("PUT slow1: result %d once the segment was there", r.res)
		}
		mustBeDurable(t, st.WAL, r.lsn, "PUT slow1")
	case <-time.After(5 * time.Second):
		t.Fatal("PUT slow1 still waits 5 s after the next segment was preallocated")
	}
}

// TestFullVolumeIsUsedUpBeforeAWriteIsRefused: records of random sizes, one at a time (each made durable before the
// next is written), on a volume with room for a few segments. The log must take a record exactly when it fits in the
// segment it is in or, if not, when the volume gave another segment, and refuse it, with the volume's refusal
// behind it, when not: whatever fits in the tail of the last segment is used before the first refusal that
// matters. The model is the writer's: a record is placed at the end of the segment if it fits, else at the start of
// the next one (the tail is wasted).
func TestFullVolumeIsUsedUpBeforeAWriteIsRefused(t *testing.T) {
	for seed := uint64(1); seed <= 12; seed++ {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 5))
			segs := 1 + rng.IntN(5) // segments after the first
			vol := newVolume(segs)
			useVolume(t, vol)
			fastRetry(t)
			dir := t.TempDir()
			st, eng := openWith(t, dir, Hooks{})
			sizes := []int{0, 3, 20, 80, 200, 500, 900, 1300, 1700}
			off, left := int64(0), segs
			acked := map[string]int{}
			refused := 0
			for i := 0; refused < 6 && i < 1000; i++ {
				n := sizes[rng.IntN(len(sizes))]
				key := fmt.Sprintf("k%03d", i)
				res := int64(1+4+len(key)+4+n+24) + headerBytes + trailerBytes
				want := engine.OK
				switch {
				case off+res <= SegmentBytes:
					off += res
				case left > 0:
					left--
					off = res
				default:
					want = engine.NoSpace
				}
				r := putN(eng, key, n)
				if r.res != want {
					t.Fatalf("record %d of %d bytes: result %d, want %d (segment offset %d of %d, %d segments left on the volume)",
						i, res, r.res, want, off, SegmentBytes, left)
				}
				if r.res == engine.OK {
					mustBeDurable(t, st.WAL, r.lsn, fmt.Sprintf("record %d", i))
					acked[key] = n
				} else {
					refused++
					if vol.left() != 0 {
						t.Fatalf("record %d was refused with room for %d segments on the volume", i, vol.left())
					}
				}
			}
			closeStore(st)
			st2, eng2, err := openStore(dir, true)
			if err != nil {
				t.Fatal(err)
			}
			defer closeStore(st2)
			for key, n := range acked {
				if _, v, res, _ := eng2.Get([]byte(key)); res != engine.OK || len(v) != n {
					t.Fatalf("after a restart GET %s: result %d, %d bytes, want %d", key, res, len(v), n)
				}
			}
		})
	}
}

// TestEveryAdmittedWriteIsMadeDurableOnAFillingVolume: clients write records of all sizes at once, so the writer's
// queue builds up, until the volume has no room: every write answered OK is durable and recovered, a write answered
// NO_SPACE has no effect and comes only after the volume refused a segment, and the log takes writes again when the
// volume has room.
func TestEveryAdmittedWriteIsMadeDurableOnAFillingVolume(t *testing.T) {
	for seed := uint64(1); seed <= 40; seed++ {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) { fillVolume(t, seed) })
	}
}

func fillVolume(t *testing.T, seed uint64) {
	rng := rand.New(rand.NewPCG(seed, 99))
	vol := newVolume(1 + rng.IntN(5))
	useVolume(t, vol)
	fastRetry(t)
	dir := t.TempDir()
	st, eng := openWith(t, dir, Hooks{})
	sizes := []int{0, 5, 40, 150, 400, 900, 1400, 1700}
	type ack struct {
		key string
		n   int
		lsn uint64
	}
	var (
		mu      sync.Mutex
		acked   []ack
		refused []string
		early   []string // refusals while the volume had room
		stop    = make(chan struct{})
		once    sync.Once
		wg      sync.WaitGroup
	)
	for c, clients := 0, 1+rng.IntN(6); c < clients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, uint64(c)))
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				n := sizes[rng.IntN(len(sizes))]
				key := fmt.Sprintf("%c%03d", 'a'+c, i)
				r := putN(eng, key, n)
				mu.Lock()
				switch r.res {
				case engine.OK:
					acked = append(acked, ack{key, n, r.lsn})
				case engine.NoSpace:
					refused = append(refused, key)
					if vol.left() != 0 {
						early = append(early, key)
					}
					once.Do(func() { close(stop) })
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(early) > 0 {
		t.Fatalf("writes %v were refused (NO_SPACE) while the volume had room for %d segments", early, vol.left())
	}
	var last uint64
	for _, a := range acked {
		last = max(last, a.lsn)
	}
	mustBeDurable(t, st.WAL, last, fmt.Sprintf("the last of %d acknowledged writes", len(acked)))
	closeStore(st)
	st2, eng2, err := openStore(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range acked {
		if _, v, res, _ := eng2.Get([]byte(a.key)); res != engine.OK || len(v) != a.n {
			t.Fatalf("after a restart GET %s: result %d, %d bytes, want %d", a.key, res, len(v), a.n)
		}
	}
	for _, key := range refused {
		if _, _, res, _ := eng2.Get([]byte(key)); res != engine.NotFound {
			t.Fatalf("the refused write %s left a trace: GET is %d", key, res)
		}
	}
	// The volume has room again: writes resume, without a restart.
	vol.grow(2)
	var resumed putResult
	waitFor(t, "writes to resume", 5*time.Second, func() bool { resumed = putN(eng2, "resume", 100); return resumed.res == engine.OK })
	mustBeDurable(t, st2.WAL, resumed.lsn, "the first write after the volume has room")
	closeStore(st2)
}

// TestWrittenRecordsReleaseTheirValues: a burst of writes leaves the queue with a long array, which the writes after it
// use up slot by slot. A record that has been written must not keep its value there: the engine lets go of it as soon
// as the key is written again, and the memory counts against REQ-F1-RES-002.
func TestWrittenRecordsReleaseTheirValues(t *testing.T) {
	st, eng := openWith(t, t.TempDir(), Hooks{})
	w := st.WAL
	w.mu.Lock()
	w.queue = make([]pending, 0, 64)
	slots := w.queue[:cap(w.queue)]
	w.mu.Unlock()
	const n = 10
	for i := 0; i < n; i++ {
		mustPut(t, eng, st, "k", 10)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if left := cap(w.queue); left != len(slots)-n {
		t.Fatalf("the queue has %d free slots after %d records, want %d: it uses another array", left, n, len(slots)-n)
	}
	for i := range slots {
		if slots[i].m.Value != nil {
			t.Fatalf("the slot of record %d still holds its value of %d bytes after it was written", i+1, len(slots[i].m.Value))
		}
	}
}

// TestInterruptedPreallocationIsNotAFullVolume: a signal can interrupt the fallocate that reserves a segment (tmpfs checks
// for signals while it allocates): the call fails with EINTR. That is not a volume that refuses the space: the log tries
// again at once and gets its segment, and does not answer NO_SPACE with room on the volume until its next try (here an
// hour away).
func TestInterruptedPreallocationIsNotAFullVolume(t *testing.T) {
	vol := newVolume(100)
	vol.signals = 3
	useVolume(t, vol)
	old := retryEvery
	retryEvery = time.Hour
	t.Cleanup(func() { retryEvery = old })
	st, eng := openWith(t, t.TempDir(), Hooks{})
	waitFor(t, "the next segment", 5*time.Second, func() bool { return nextSegment(st.WAL) })
	if full(st.WAL) {
		t.Fatal("a signal interrupted the preallocation of the next segment, and the log takes the volume for full")
	}
	if left := vol.left(); left != 99 {
		t.Fatalf("the volume gave %d segments, want 1", 100-left)
	}
	for i := 0; i < 3; i++ { // across the segment boundary: the first segment holds one record of this size
		r := putN(eng, fmt.Sprintf("k%d", i), big)
		if r.res != engine.OK {
			t.Fatalf("PUT k%d: result %d", i, r.res)
		}
		mustBeDurable(t, st.WAL, r.lsn, fmt.Sprintf("PUT k%d", i))
	}
}

// fallocateAgain is the real fallocate, again if a signal interrupts it (tmpfs checks for signals while it allocates). The
// simulated volume has counted the segment it gives before it calls it: an interrupted call must not use the segment up.
func fallocateAgain(fd int, mode uint32, off, length int64) error {
	for {
		if err := syscall.Fallocate(fd, mode, off, length); err != syscall.EINTR {
			return err
		}
	}
}
