// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package persist

// Deterministic crash tests for the write-ahead log (REQ-F1-REC-001, REC-004, REC-005).
//
// The fault model: write(2) data stays in a volatile cache until the file is fsync'ed; a power loss drops it
// ("drop") or keeps, for each file on its own, a prefix in write order ("torn"); creating, renaming, removing,
// truncating and fallocating are durable when they return. The log's writers are sequential (one pwrite of a whole
// batch, then fdatasync), so what a cut before an fsync leaves of that batch is a prefix of its bytes by offset, and
// everything after it is still zero because segments are preallocated.
//
// The tests run the real writer on a real directory, keep an image of the files after every acknowledged write,
// and build from those images the disks a power loss at each fsync boundary can leave: the durable files up to
// the previous fsync plus a prefix of the batch in flight. The real recovery (and, for the chains, the real
// Open) then runs on each of them.

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"kvref/internal/engine"
)

func TestMain(m *testing.M) {
	// Small segments: a few dozen batches rotate the log several times and every crash image stays small.
	SegmentBytes = 2 << 10
	os.Exit(m.Run())
}

var universe = []string{"k0", "k1", "k2", "k3", "k4", "k5"}

// ---------------------------------------------------------------- disk images

// diskImage is the content of a data directory: file name to bytes.
type diskImage map[string][]byte

func isDataFile(name string) bool {
	return (strings.HasPrefix(name, "wal-") && strings.HasSuffix(name, ".log")) ||
		(strings.HasPrefix(name, "snap-") && strings.HasSuffix(name, ".dat"))
}

// readImage reads the log segments and snapshots of dir (temporary files are not part of the durable state).
func readImage(dir string) (diskImage, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	im := diskImage{}
	for _, e := range ents {
		if !isDataFile(e.Name()) {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		im[e.Name()] = b
	}
	return im, nil
}

func mustRead(t testing.TB, dir string) diskImage {
	t.Helper()
	im, err := readImage(dir)
	if err != nil {
		t.Fatal(err)
	}
	return im
}

// writeImage makes dir hold exactly the files of im.
func writeImage(dir string, im diskImage) error {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range ents {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	for name, b := range im {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o644); err != nil {
			return err
		}
	}
	return nil
}

func mustWrite(t testing.TB, dir string, im diskImage) {
	t.Helper()
	if err := writeImage(dir, im); err != nil {
		t.Fatal(err)
	}
}

func (im diskImage) clone() diskImage {
	c := make(diskImage, len(im))
	for k, v := range im {
		c[k] = append([]byte(nil), v...)
	}
	return c
}

// names returns the sorted file names with the given prefix.
func (im diskImage) names(prefix string) []string {
	var out []string
	for n := range im {
		if strings.HasPrefix(n, prefix) {
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

func isZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// parallel runs fn(worker, i) for every i in [0, n) on all CPUs and returns the first error.
func parallel(n int, fn func(worker, i int) error) error {
	workers := runtime.GOMAXPROCS(0)
	var next atomic.Int64
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				if err := fn(w, i); err != nil {
					errs <- err
					next.Store(int64(n))
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	return <-errs
}

// ---------------------------------------------------------------- the log as an independent model sees it

// batchInfo is one batch of a segment, parsed without the recovery code.
type batchInfo struct {
	seg        string
	start, end int64
	first      uint64
	recs       []engine.Mutation
}

func (b batchInfo) lastLSN() uint64 { return b.first + uint64(len(b.recs)) - 1 }

func parseBatches(t testing.TB, im diskImage) []batchInfo {
	t.Helper()
	var out []batchInfo
	for _, name := range im.names("wal-") {
		data := im[name]
		for off := int64(0); off+headerBytes <= int64(len(data)) && !isZero(data[off:off+headerBytes]); {
			h := data[off : off+headerBytes]
			if binary.BigEndian.Uint32(h) != batchMagic {
				t.Fatalf("%s at %d: no batch", name, off)
			}
			count := binary.BigEndian.Uint32(h[4:])
			e := off + headerBytes + int64(binary.BigEndian.Uint32(h[16:])) + trailerBytes
			b := batchInfo{seg: name, start: off, end: e, first: binary.BigEndian.Uint64(h[8:])}
			body := data[off+headerBytes : e-trailerBytes]
			for i := uint32(0); i < count; i++ {
				m, rest, ok := decodeRecord(body)
				if !ok {
					t.Fatalf("%s at %d: bad record", name, off)
				}
				b.recs = append(b.recs, m)
				body = rest
			}
			out = append(out, b)
			off = e
		}
	}
	return out
}

// model is the key space as the acknowledged log records define it: the oracle recovery is held to.
type model map[string]modelEntry

type modelEntry struct {
	ver  uint64
	val  []byte
	live bool
}

func (m model) apply(recs []engine.Mutation) {
	for _, r := range recs {
		if r.Kind == engine.MutPut {
			m[r.Key] = modelEntry{r.Version, r.Value, true}
		} else {
			m[r.Key] = modelEntry{r.Version, nil, false}
		}
	}
}

func (m model) clone() model {
	c := make(model, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

// engineModel reads the live state of eng as a model.
func engineModel(eng *engine.Engine) model {
	m := model{}
	for _, k := range universe {
		if ver, val, res, _ := eng.Get([]byte(k)); res == engine.OK {
			m[k] = modelEntry{ver, val, true}
		}
	}
	return m
}

// stateError is nil when eng holds exactly the live keys of m, with their versions and values. Keys the model
// holds as tombstones or lacks must read as NotFound.
func stateError(eng *engine.Engine, m model, what string) error {
	live := int64(0)
	for _, k := range universe {
		ver, val, res, _ := eng.Get([]byte(k))
		if e, ok := m[k]; ok && e.live {
			live++
			if res != engine.OK || ver != e.ver || !bytes.Equal(val, e.val) {
				return fmt.Errorf("%s: key %s is (res %d, version %d, %d bytes), acknowledged version %d with %d bytes",
					what, k, res, ver, len(val), e.ver, len(e.val))
			}
		} else if res != engine.NotFound {
			return fmt.Errorf("%s: key %s is back (res %d, version %d), acknowledged as absent", what, k, res, ver)
		}
	}
	if l, _, _ := eng.Stats(); l != live {
		return fmt.Errorf("%s: %d live keys, acknowledged %d", what, l, live)
	}
	return nil
}

func checkState(t testing.TB, eng *engine.Engine, m model, what string) {
	t.Helper()
	if err := stateError(eng, m, what); err != nil {
		t.Fatal(err)
	}
}

// ---------------------------------------------------------------- running the real writer

func failOnFatal(event string, err error) { panic(fmt.Sprint("fatal: ", event, ": ", err)) }

type testOp struct {
	key string
	del bool
	n   int    // value length
	ttl uint64 // ms
}

// submit logs one operation and returns its version and LSN; it waits while the log has no room (the next
// segment is being preallocated). The LSN is 0 for an operation that logs nothing.
func submit(eng *engine.Engine, o testOp, tag byte) (ver uint64, lsn uint64, err error) {
	val := bytes.Repeat([]byte{tag}, o.n)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		var res engine.Result
		if o.del {
			ver, res, lsn = eng.Delete([]byte(o.key), false, 0)
		} else {
			ver, res, lsn = eng.Put([]byte(o.key), val, false, 0, o.ttl)
		}
		switch res {
		case engine.OK:
			return ver, lsn, nil
		case engine.NotFound:
			return 0, 0, nil
		case engine.NoSpace:
			if time.Now().After(deadline) {
				return 0, 0, errors.New("the log stayed full")
			}
		default:
			return 0, 0, fmt.Errorf("unexpected result %d", res)
		}
	}
}

func mustSubmit(t testing.TB, eng *engine.Engine, o testOp, tag byte) (uint64, uint64) {
	t.Helper()
	ver, lsn, err := submit(eng, o, tag)
	if err != nil {
		t.Fatal(err)
	}
	return ver, lsn
}

// quiesce waits for a background preallocation in progress, so that nothing creates files in the directory.
func quiesce() {
	preallocMu.Lock()
	preallocMu.Unlock() //nolint:staticcheck // waiting for the holder is the point
}

// openStore recovers dir and returns a running store with the engine logging to it.
func openStore(dir string, alwaysSync bool) (*Store, *engine.Engine, error) {
	eng := engine.New(1 << 30)
	eng.OwnValues() // as the server does; recoverImage covers an engine that keeps the values it is given
	st, err := Open(dir, alwaysSync, eng, Hooks{Fatal: failOnFatal})
	if err != nil {
		return nil, nil, err
	}
	eng.SetLog(st.Append)
	return st, eng, nil
}

func mustOpen(t testing.TB, dir string, alwaysSync bool) (*Store, *engine.Engine) {
	t.Helper()
	st, eng, err := openStore(dir, alwaysSync)
	if err != nil {
		t.Fatal(err)
	}
	return st, eng
}

func closeStore(st *Store) {
	st.Close()
	quiesce()
}

// workload is a script of rounds of one to three operations (queued together, so the writer may group them
// into one batch), with values of one to 300 bytes, deletes, and keys with a TTL.
func workload(seed uint64, rounds int) [][]testOp {
	rng := rand.New(rand.NewPCG(seed, 7))
	sizes := []int{1, 8, 33, 60, 120, 300}
	var out [][]testOp
	for r := 0; r < rounds; r++ {
		var ops []testOp
		for i, n := 0, 1+rng.IntN(3); i < n; i++ {
			o := testOp{key: universe[rng.IntN(len(universe))], n: sizes[rng.IntN(len(sizes))]}
			switch rng.IntN(8) {
			case 0, 1:
				o.del = true
			case 2:
				o.ttl = 3600_000
			}
			ops = append(ops, o)
		}
		out = append(out, ops)
	}
	return out
}

// runRounds runs rounds against the open store, each acknowledged before the next starts.
func runRounds(t testing.TB, st *Store, eng *engine.Engine, rounds [][]testOp, tag int) {
	t.Helper()
	for r, ops := range rounds {
		var last uint64
		for i, o := range ops {
			if _, lsn := mustSubmit(t, eng, o, byte(tag+r*4+i)); lsn > last {
				last = lsn
			}
		}
		st.WAL.WaitDurable(last)
	}
}

// runWorkload runs the script against the real log (sync=always) in dir and closes the store.
func runWorkload(t testing.TB, dir string, rounds [][]testOp) {
	t.Helper()
	st, eng := mustOpen(t, dir, true)
	runRounds(t, st, eng, rounds, 1)
	closeStore(st)
}

// recoverImage lays im out in dir and runs the recovery on it, returning what it rebuilt. The log it leaves open
// is closed.
func recoverImage(dir string, im diskImage) (*engine.Engine, *WAL, error) {
	if err := writeImage(dir, im); err != nil {
		return nil, nil, err
	}
	eng := engine.New(1 << 30)
	w, _, _, err := recoverState(dir, eng)
	if err == nil && w.seg != nil {
		w.seg.Close()
	}
	return eng, w, err
}

// ---------------------------------------------------------------- tears at every fsync boundary

// durableBefore is the disk when the fsync of batch b is about to start: every earlier batch is on disk, the
// segment of b exists (a log segment is created, zero-filled, before its first batch is written), and later
// segments do not exist yet.
func durableBefore(final diskImage, b batchInfo) diskImage {
	img := diskImage{}
	for _, name := range final.names("snap-") {
		img[name] = append([]byte(nil), final[name]...)
	}
	for _, name := range final.names("wal-") {
		switch {
		case name < b.seg:
			img[name] = append([]byte(nil), final[name]...)
		case name == b.seg:
			img[name] = make([]byte, len(final[name]))
			copy(img[name], final[name][:b.start])
		}
	}
	return img
}

// cutPoints returns the numbers of bytes of a batch of the given width that a power loss may keep and the test
// tries: all of them for a batch of up to 200 bytes; for a larger one the header and the start of the body, the
// end of the body and the trailer, and every 7th byte between.
func cutPoints(width int) []int {
	var ks []int
	for k := 0; k <= width; k++ {
		if width <= 200 || k <= headerBytes+8 || k >= width-trailerBytes-8 || k%7 == 0 {
			ks = append(ks, k)
		}
	}
	return ks
}

// TestTornWriteAtEveryFsyncBoundary: for each batch of a scripted workload that rotates the log several times,
// and for the numbers of its bytes a power loss may keep (every one of the 8 bytes of the commit trailer among
// them), recovery succeeds, holds exactly the acknowledged writes (plus the batch itself when all of it
// survived), leaves the segment zero from the end of the log on, and the log accepts new writes.
func TestTornWriteAtEveryFsyncBoundary(t *testing.T) {
	dir := t.TempDir()
	runWorkload(t, dir, workload(1, 60))
	final := mustRead(t, dir)
	batches := parseBatches(t, final)
	if n := len(final.names("wal-")); n < 5 || len(batches) < 50 {
		t.Fatalf("the workload made %d segments and %d batches: too little to be a test", n, len(batches))
	}
	type cut struct{ j, k int }
	var cuts []cut
	multi := 0
	acked := make([]model, len(batches)+1) // the acknowledged state before batch j
	acked[0] = model{}
	for j, b := range batches {
		for _, k := range cutPoints(int(b.end - b.start)) {
			cuts = append(cuts, cut{j, k})
		}
		acked[j+1] = acked[j].clone()
		acked[j+1].apply(b.recs)
		if len(b.recs) > 1 {
			multi++
		}
	}
	workers := runtime.GOMAXPROCS(0)
	scratch, probe := make([]string, workers), make([]string, workers)
	for w := range scratch {
		scratch[w], probe[w] = t.TempDir(), t.TempDir()
	}
	var probed atomic.Int64
	err := parallel(len(cuts), func(w, i int) error {
		j, k := cuts[i].j, cuts[i].k
		b := batches[j]
		width := int(b.end - b.start)
		img := durableBefore(final, b)
		copy(img[b.seg][b.start:], final[b.seg][b.start:b.start+int64(k)])
		what := fmt.Sprintf("batch %d of %d (LSN %d, %d bytes) with %d bytes surviving", j, len(batches), b.first, width, k)
		eng, rec, err := recoverImage(scratch[w], img)
		if err != nil {
			return fmt.Errorf("%s: recovery failed: %v", what, err)
		}
		want, end, last := acked[j], b.start, b.first-1
		if k == width { // (the last byte of a batch is never 0, so the image of a shorter one is not complete)
			want, end, last = acked[j+1], b.end, b.lastLSN()
		}
		if err := stateError(eng, want, what); err != nil {
			return err
		}
		if rec.segOff != end || rec.nextLSN != last+1 {
			return fmt.Errorf("%s: the log ends at %d with next LSN %d, want %d and %d", what, rec.segOff, rec.nextLSN, end, last+1)
		}
		after, err := readImage(scratch[w])
		if err != nil {
			return err
		}
		if !isZero(after[b.seg][end:]) {
			return fmt.Errorf("%s: bytes are left after the end of the log", what)
		}
		// The recovered log must take new writes: open a store on a sample of the recovered disks.
		if k == 0 || k == width || k == width/2 || (k >= width-trailerBytes && j%3 == 0) {
			probed.Add(1)
			return appendAndRecover(probe[w], after, want, what)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d batches (%d of several records) in %d segments: %d crash images, %d of them also appended to",
		len(batches), multi, len(final.names("wal-")), len(cuts), probed.Load())
}

// appendAndRecover opens a store on the recovered disk im (in dir), checks it, appends two writes, closes it and
// recovers again: the old data and the new writes must all be there.
func appendAndRecover(dir string, im diskImage, want model, what string) error {
	if err := writeImage(dir, im); err != nil {
		return err
	}
	st, eng, err := openStore(dir, true)
	if err != nil {
		return fmt.Errorf("%s: opening the recovered log: %v", what, err)
	}
	if err := stateError(eng, want, what+", on open"); err != nil {
		return err
	}
	want = want.clone()
	var last uint64
	for i, o := range []testOp{{key: "k1", n: 40}, {key: "k4", n: 5}} {
		if _, last, err = submit(eng, o, byte(200+i)); err != nil {
			return err
		}
	}
	st.WAL.WaitDurable(last)
	for _, k := range []string{"k1", "k4"} {
		ver, val, _, _ := eng.Get([]byte(k))
		want[k] = modelEntry{ver, val, true}
	}
	closeStore(st)
	again, err := readImage(dir)
	if err != nil {
		return err
	}
	eng2, _, err := recoverImage(dir, again)
	if err != nil {
		return fmt.Errorf("%s: recovery after appending failed: %v", what, err)
	}
	return stateError(eng2, want, what+", after appending")
}

// ---------------------------------------------------------------- the E2E-004 sequence, in process

// TestFaultSequenceChain replays the sequence of the crash-history test (kill, drop, torn, snapshot + torn,
// drop, torn, and more of the same) with many tear points, a third of them inside the commit trailer, each fault
// followed by a recovery that must serve every acknowledged write and take the next writes. It checks versions
// too: a PUT after a recovery gets the version after the one acknowledged before the crash, tombstones included.
func TestFaultSequenceChain(t *testing.T) {
	faults := []string{"kill", "drop", "torn", "snapshot+torn", "drop", "torn", "torn", "snapshot+torn", "torn", "kill"}
	var cuts, trailerCuts atomic.Int64
	dirs := make([]string, 24)
	for i := range dirs {
		dirs[i] = t.TempDir()
	}
	err := parallel(len(dirs), func(_, i int) error {
		seed, dir := uint64(i+1), dirs[i]
		rng := rand.New(rand.NewPCG(seed, 11))
		disk := diskImage{}
		truth := model{}
		for round, fault := range faults {
			where := fmt.Sprintf("seed %d, recovery %d (before %s)", seed, round, fault)
			if err := writeImage(dir, disk); err != nil {
				return err
			}
			st, eng, err := openStore(dir, true)
			if err != nil {
				return fmt.Errorf("%s: %v", where, err)
			}
			if err := stateError(eng, truth, where); err != nil {
				return err
			}
			for i, n := 0, 3+rng.IntN(8); i < n; i++ {
				o := testOp{key: universe[rng.IntN(len(universe))], del: rng.IntN(4) == 0, n: 1 + rng.IntN(300)}
				tag := byte(round*20 + i)
				prev := truth[o.key]
				ver, lsn, err := submit(eng, o, tag)
				if err != nil {
					return err
				}
				if lsn == 0 {
					continue
				}
				if ver != prev.ver+1 {
					return fmt.Errorf("%s: %s got version %d after %d was acknowledged", where, o.key, ver, prev.ver)
				}
				st.WAL.WaitDurable(lsn)
				if o.del {
					truth[o.key] = modelEntry{ver, nil, false}
				} else {
					truth[o.key] = modelEntry{ver, bytes.Repeat([]byte{tag}, o.n), true}
				}
			}
			if strings.HasPrefix(fault, "snapshot") {
				if _, err := st.Snapshot(); err != nil {
					return err
				}
			}
			before, err := readImage(dir)
			if err != nil {
				return err
			}
			// The write in flight at the cut.
			o := testOp{key: universe[rng.IntN(len(universe))], n: 1 + rng.IntN(300)}
			ver, lsn, err := submit(eng, o, 250)
			if err != nil {
				return err
			}
			if want := truth[o.key].ver + 1; ver != want {
				return fmt.Errorf("%s: the write in flight got version %d, want %d", where, ver, want)
			}
			st.WAL.WaitDurable(lsn)
			after, err := readImage(dir)
			if err != nil {
				return err
			}
			closeStore(st)
			width := runWidth(before, after)
			k := 0 // drop
			switch fault {
			case "kill":
				k = width // a SIGKILL loses nothing
			case "torn", "snapshot+torn":
				if rng.IntN(3) == 0 {
					k = width - 1 - rng.IntN(trailerBytes-1) // inside the commit trailer
					trailerCuts.Add(1)
				} else {
					k = rng.IntN(width + 1)
				}
			}
			disk = cutImage(before, after, k)
			if k == width {
				truth[o.key] = modelEntry{ver, bytes.Repeat([]byte{250}, o.n), true}
			}
			cuts.Add(1)
		}
		if err := writeImage(dir, disk); err != nil {
			return err
		}
		st, eng, err := openStore(dir, true)
		if err != nil {
			return fmt.Errorf("seed %d, last recovery: %v", seed, err)
		}
		defer closeStore(st)
		return stateError(eng, truth, fmt.Sprintf("seed %d, last recovery", seed))
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d cuts, %d of them inside the commit trailer", cuts.Load(), trailerCuts.Load())
}

// runWidth is the length of the run of bytes that differs between two images (a log append).
func runWidth(before, after diskImage) int {
	n := 0
	for name, a := range after {
		b, ok := before[name]
		if !ok {
			b = make([]byte, len(a))
		}
		if bytes.Equal(a, b) {
			continue
		}
		lo, hi := 0, len(a)
		for a[lo] == b[lo] {
			lo++
		}
		for a[hi-1] == b[hi-1] {
			hi--
		}
		n = hi - lo
	}
	return n
}

// cutImage is the image after a log append of which only the first k bytes have survived.
func cutImage(before, after diskImage, k int) diskImage {
	img := diskImage{}
	for name, a := range after {
		b, ok := before[name]
		if !ok {
			b = make([]byte, len(a))
		}
		img[name] = append([]byte(nil), b...)
		if bytes.Equal(a, b) {
			continue
		}
		lo := 0
		for a[lo] == b[lo] {
			lo++
		}
		copy(img[name][lo:], a[lo:lo+k])
	}
	return img
}

// ---------------------------------------------------------------- damage to acknowledged data

// encodeBatch encodes recs as the writer does: header, body, commit trailer.
func encodeBatch(first uint64, recs []engine.Mutation) []byte {
	var buf []byte
	body := 0
	for i := range recs {
		body += recordSize(&recs[i])
	}
	buf = binary.BigEndian.AppendUint32(buf, batchMagic)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(recs)))
	buf = binary.BigEndian.AppendUint64(buf, first)
	buf = binary.BigEndian.AppendUint32(buf, uint32(body))
	buf = binary.BigEndian.AppendUint32(buf, 0)
	buf = binary.BigEndian.AppendUint32(buf, 0)
	for i := range recs {
		buf = encodeRecord(buf, &recs[i])
	}
	binary.BigEndian.PutUint32(buf[20:], crc32.Checksum(buf[headerBytes:], castagnoli))
	binary.BigEndian.PutUint32(buf[24:], crc32.Checksum(buf[:24], castagnoli))
	buf = binary.BigEndian.AppendUint32(buf, crc32.Checksum(buf, castagnoli))
	return binary.BigEndian.AppendUint32(buf, commitMagic)
}

// segmentWith is a segment holding the given batches and zeros.
func segmentWith(batches ...[]byte) []byte {
	seg := make([]byte, SegmentBytes)
	off := 0
	for _, b := range batches {
		off += copy(seg[off:], b)
	}
	return seg
}

func put(key string, ver uint64, val []byte) engine.Mutation {
	return engine.Mutation{Kind: engine.MutPut, Key: key, Value: val, Version: ver}
}

// TestTornTrailerShapes pins what recovery accepts of the newest batch when its trailer is not valid: exactly what
// a write cut short leaves (the first bytes of the batch's own trailer, then zeros, then nothing), and only in
// the newest segment. Every other trailer is damage to a batch that may have been acknowledged.
func TestTornTrailerShapes(t *testing.T) {
	a := encodeBatch(1, []engine.Mutation{put("k0", 1, bytes.Repeat([]byte{1}, 20))})
	b := encodeBatch(2, []engine.Mutation{put("k1", 1, bytes.Repeat([]byte{2}, 21)), put("k0", 2, []byte("two"))})
	// The helper encodes what the writer writes.
	dir := t.TempDir()
	st, eng := mustOpen(t, dir, true)
	_, lsn := mustSubmit(t, eng, testOp{key: "k0", n: 20}, 1)
	st.WAL.WaitDurable(lsn)
	closeStore(st)
	real := mustRead(t, dir)
	if got := real[real.names("wal-")[0]][:len(a)]; !bytes.Equal(got, a) {
		t.Fatalf("the test's encoding differs from the writer's:\n% x\n% x", got, a)
	}
	wantA := model{"k0": {1, bytes.Repeat([]byte{1}, 20), true}}
	wantAB := model{"k0": {2, []byte("two"), true}, "k1": {1, bytes.Repeat([]byte{2}, 21), true}}
	trailer := len(a) + len(b) - trailerBytes // offset of b's trailer in the segment
	name := segName(1)
	differs := func(c byte) byte { // a nonzero byte other than c
		if c == 1 {
			return 2
		}
		return 1
	}
	type shape struct {
		name    string
		edit    func(seg []byte)
		later   bool // a newer segment exists, so this one is not the newest
		want    model
		corrupt bool
	}
	var shapes []shape
	shapes = append(shapes, shape{name: "complete", edit: func([]byte) {}, want: wantAB})
	for i := 0; i < trailerBytes; i++ {
		shapes = append(shapes, shape{
			name: fmt.Sprintf("only the first %d bytes of the trailer", i),
			edit: func(seg []byte) { clear(seg[trailer+i : trailer+trailerBytes]) },
			want: wantA,
		})
	}
	shapes = append(shapes, shape{name: "header and body cut", edit: func(seg []byte) { clear(seg[len(a)+40 : len(a)+len(b)]) }, want: wantA})
	for i := 1; i < trailerBytes; i++ {
		shapes = append(shapes,
			shape{
				name: fmt.Sprintf("first %d bytes of the trailer, then another byte", i),
				edit: func(seg []byte) {
					clear(seg[trailer+i : trailer+trailerBytes])
					seg[trailer+i] = differs(b[len(b)-trailerBytes+i])
				},
				corrupt: true,
			},
			shape{
				name:    fmt.Sprintf("trailer bytes %d.. only, the first %d zeroed", i, i),
				edit:    func(seg []byte) { clear(seg[trailer : trailer+i]) },
				corrupt: true,
			},
			shape{
				name: fmt.Sprintf("first %d bytes of the trailer and data after the batch", i),
				edit: func(seg []byte) {
					clear(seg[trailer+i : trailer+trailerBytes])
					seg[trailer+trailerBytes+5] = 1
				},
				corrupt: true,
			},
			shape{
				name: fmt.Sprintf("first %d bytes of the trailer and a damaged body", i),
				edit: func(seg []byte) {
					clear(seg[trailer+i : trailer+trailerBytes])
					seg[len(a)+headerBytes+3] ^= 0x10
				},
				corrupt: true,
			},
			shape{
				name:    fmt.Sprintf("first %d bytes of the trailer, in a segment that is not the newest", i),
				edit:    func(seg []byte) { clear(seg[trailer+i : trailer+trailerBytes]) },
				later:   true,
				corrupt: true,
			})
	}
	shapes = append(shapes, shape{name: "no trailer, in a segment that is not the newest", edit: func(seg []byte) { clear(seg[trailer:]) }, later: true, corrupt: true})
	scratch := t.TempDir()
	for _, sh := range shapes {
		seg := segmentWith(a, b)
		sh.edit(seg)
		img := diskImage{name: seg}
		if sh.later {
			img[segName(4)] = make([]byte, SegmentBytes)
		}
		eng2, _, err := recoverImage(scratch, img)
		if sh.corrupt {
			var ce *CorruptionError
			if !errors.As(err, &ce) || ce.File != name || ce.Offset != int64(len(a)) {
				t.Errorf("%s: want a CorruptionError at offset %d, got %v", sh.name, len(a), err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", sh.name, err)
			continue
		}
		if err := stateError(eng2, sh.want, sh.name); err != nil {
			t.Error(err)
		}
	}
}

// TestTrailerBitFlips: whatever the checksum of the newest batch is (above all one that ends in zeros or in a byte with a
// single bit, which a trailer that ends with the checksum could not protect), a changed bit in its trailer never looks
// like a write cut short.
func TestTrailerBitFlips(t *testing.T) {
	var zero, single []byte // batches whose checksum ends in 0, and in a byte with one bit set
	for v := 0; (zero == nil || single == nil) && v < 10000; v++ {
		b := encodeBatch(1, []engine.Mutation{put("k0", 1, []byte(fmt.Sprintf("value-%d", v)))})
		switch last := b[len(b)-5]; {
		case last == 0:
			zero = b
		case last&(last-1) == 0:
			single = b
		}
	}
	if zero == nil || single == nil {
		t.Fatal("no batch with the wanted checksum")
	}
	scratch := t.TempDir()
	for _, b := range [][]byte{zero, single} {
		for bit := (len(b) - trailerBytes) * 8; bit < len(b)*8; bit++ {
			seg := segmentWith(b)
			seg[bit/8] ^= 1 << (bit % 8)
			_, _, err := recoverImage(scratch, diskImage{segName(1): seg})
			var ce *CorruptionError
			if !errors.As(err, &ce) || ce.Offset != 0 {
				t.Errorf("trailer % x, bit %d: %v, want a CorruptionError at offset 0", b[len(b)-trailerBytes:], bit, err)
			}
		}
	}
}

// flipper flips single bits of one data directory, laid out once, and runs the recovery on it. A recovery that
// fails leaves the files as they were, so the bit is flipped back and the next one tried at once; the engine such
// recoveries load into is thrown away from time to time (what a failed recovery loaded is of no interest).
type flipper struct {
	dir string
	eng *engine.Engine
	n   int
}

func newFlipper(dir string, clean diskImage) (*flipper, error) {
	if err := writeImage(dir, clean); err != nil {
		return nil, err
	}
	return &flipper{dir: dir, eng: engine.New(1 << 30)}, nil
}

// try flips bit of byte off of file, recovers and returns the error of the recovery. After a recovery that succeeded
// the files may have changed: the flipper is of no use any more.
func (f *flipper) try(file string, off int64, bit int) error {
	path := filepath.Join(f.dir, file)
	fd, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer fd.Close()
	var b [1]byte
	if _, err := fd.ReadAt(b[:], off); err != nil {
		return err
	}
	orig := b
	b[0] ^= 1 << bit
	if _, err := fd.WriteAt(b[:], off); err != nil {
		return err
	}
	if f.n++; f.n%256 == 0 {
		f.eng = engine.New(1 << 30)
	}
	w, _, _, err := recoverState(f.dir, f.eng)
	if err == nil {
		w.seg.Close()
		return nil
	}
	if _, werr := fd.WriteAt(orig[:], off); werr != nil {
		return werr
	}
	return err
}

// TestBitFlipsInAcknowledgedBatches: every single bit of the last batches, of every header and trailer and of a
// sample of the bodies, flipped while the server is stopped, is detected (a CorruptionError, so exit code 3).
func TestBitFlipsInAcknowledgedBatches(t *testing.T) {
	dir := t.TempDir()
	runWorkload(t, dir, workload(2, 40))
	final := mustRead(t, dir)
	batches := parseBatches(t, final)
	acked := model{}
	for _, b := range batches {
		acked.apply(b.recs)
	}
	type pos struct {
		seg string
		off int64
	}
	var targets []pos
	rng := rand.New(rand.NewPCG(5, 5))
	for i, b := range batches {
		for off := b.start; off < b.end; off++ {
			if i >= len(batches)-3 || off < b.start+headerBytes || off >= b.end-trailerBytes || rng.IntN(6) == 0 {
				targets = append(targets, pos{b.seg, off})
			}
		}
	}
	workers := runtime.GOMAXPROCS(0)
	flippers := make([]*flipper, workers)
	for w := range flippers {
		f, err := newFlipper(t.TempDir(), final)
		if err != nil {
			t.Fatal(err)
		}
		flippers[w] = f
	}
	err := parallel(len(targets)*8, func(w, i int) error {
		p, bit := targets[i/8], i%8
		err := flippers[w].try(p.seg, p.off, bit)
		var ce *CorruptionError
		if !errors.As(err, &ce) {
			return fmt.Errorf("bit %d of byte %d of %s: %v, want a CorruptionError", bit, p.off, p.seg, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	eng, _, err := recoverImage(t.TempDir(), final)
	if err != nil {
		t.Fatal(err)
	}
	checkState(t, eng, acked, "undamaged")
}

// TestBitFlipsInSnapshot: a snapshot is all or nothing; any flipped bit is corruption.
func TestBitFlipsInSnapshot(t *testing.T) {
	dir := t.TempDir()
	st, eng := mustOpen(t, dir, true)
	var ops []testOp
	for i, k := range universe {
		ops = append(ops, testOp{key: k, n: 10 + i}, testOp{key: k, n: 9 + i})
	}
	ops = append(ops, testOp{key: "k2", del: true}, testOp{key: "k5", n: 3, ttl: 3600_000})
	runRounds(t, st, eng, [][]testOp{ops}, 1)
	if _, err := st.Snapshot(); err != nil {
		t.Fatal(err)
	}
	want := engineModel(eng)
	closeStore(st)
	final := mustRead(t, dir)
	snaps := final.names("snap-")
	if len(snaps) != 1 {
		t.Fatalf("%d snapshots", len(snaps))
	}
	eng2, _, err := recoverImage(t.TempDir(), final)
	if err != nil {
		t.Fatal(err)
	}
	checkState(t, eng2, want, "undamaged snapshot")
	workers := runtime.GOMAXPROCS(0)
	flippers := make([]*flipper, workers)
	for w := range flippers {
		f, err := newFlipper(t.TempDir(), final)
		if err != nil {
			t.Fatal(err)
		}
		flippers[w] = f
	}
	size := len(final[snaps[0]])
	err = parallel(size*8, func(w, i int) error {
		err := flippers[w].try(snaps[0], int64(i/8), i%8)
		var ce *CorruptionError
		if !errors.As(err, &ce) || ce.File != snaps[0] {
			return fmt.Errorf("bit %d of byte %d of the snapshot: %v", i%8, i/8, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestCrashDuringSnapshot: the disks a power loss can leave while a second snapshot is made (a prefix of its
// temporary file; renamed, with the first snapshot and all of the log still there; the first removed; the log
// it covered removed) all recover to the acknowledged state.
func TestCrashDuringSnapshot(t *testing.T) {
	dir := t.TempDir()
	st, eng := mustOpen(t, dir, true)
	runRounds(t, st, eng, workload(4, 14), 1)
	if _, err := st.Snapshot(); err != nil {
		t.Fatal(err)
	}
	runRounds(t, st, eng, workload(5, 14), 100)
	want := engineModel(eng)
	pre := mustRead(t, dir) // the first snapshot and the log
	if _, err := st.Snapshot(); err != nil {
		t.Fatal(err)
	}
	closeStore(st)
	post := mustRead(t, dir)
	oldSnap, newSnap := pre.names("snap-")[0], post.names("snap-")[0]
	if oldSnap == newSnap || len(pre.names("wal-")) < 2 || len(post.names("wal-")) >= len(pre.names("wal-")) {
		t.Fatalf("pre %v, post %v: the workload does not make a snapshot that trims the log", pre.names(""), post.names(""))
	}
	scratch := t.TempDir()
	tmp := strings.TrimSuffix(newSnap, ".dat") + ".tmp"
	for k := 0; k <= len(post[newSnap]); k += 1 + len(post[newSnap])/150 {
		img := pre.clone()
		img[tmp] = append([]byte(nil), post[newSnap][:k]...)
		mustWrite(t, scratch, img)
		eng2 := engine.New(1 << 30)
		w, _, _, err := recoverState(scratch, eng2)
		if err != nil {
			t.Fatalf("temporary snapshot of %d bytes: %v", k, err)
		}
		w.seg.Close()
		checkState(t, eng2, want, fmt.Sprintf("temporary snapshot of %d bytes", k))
	}
	both := pre.clone()
	both[newSnap] = post[newSnap]
	oldRemoved := both.clone()
	delete(oldRemoved, oldSnap)
	for name, img := range map[string]diskImage{"both snapshots": both, "first snapshot removed": oldRemoved, "log trimmed": post} {
		eng2, _, err := recoverImage(scratch, img)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		checkState(t, eng2, want, name)
		left := mustRead(t, scratch)
		if got := left.names(""); fmt.Sprint(got) != fmt.Sprint(post.names("")) {
			t.Fatalf("%s: recovery leaves %v, want the files after the snapshot: %v", name, got, post.names(""))
		}
	}
}

// TestFailedSnapshot: a snapshot that finds no space (its file is a link to /dev/full, which takes no byte) is reported
// and changes nothing: no file is left, the index and the log stay, and the next attempt works.
func TestFailedSnapshot(t *testing.T) {
	dir := t.TempDir()
	done := 0
	var failed error
	st, eng := openWith(t, dir, Hooks{SnapshotDone: func() { done++ }, SnapshotFailed: func(err error) { failed = err }})
	runRounds(t, st, eng, workload(3, 14), 1)
	want := engineModel(eng)
	before := mustRead(t, dir)
	tmp := filepath.Join(dir, fmt.Sprintf("snap-%020d.tmp", st.WAL.LastLSN()))
	if err := os.Symlink("/dev/full", tmp); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Snapshot(); !errors.Is(err, syscall.ENOSPC) || failed != err {
		t.Fatalf("a snapshot without space: %v (reported: %v)", err, failed)
	}
	if _, err := os.Lstat(tmp); !os.IsNotExist(err) {
		t.Fatalf("the file of the failed snapshot is still there: %v", err)
	}
	after := mustRead(t, dir)
	if fmt.Sprint(after.names("")) != fmt.Sprint(before.names("")) || st.SnapshotIndex() != 0 || done != 0 {
		t.Fatalf("files %v, before the failed snapshot %v; index %d, %d snapshots done", after.names(""),
			before.names(""), st.SnapshotIndex(), done)
	}
	if s, err := st.Snapshot(); err != nil || s != st.WAL.LastLSN() || st.SnapshotIndex() != s || done != 1 {
		t.Fatalf("the next snapshot: index %d, %v, %d done", s, err, done)
	}
	closeStore(st)
	eng2, _, err := recoverImage(t.TempDir(), mustRead(t, dir))
	if err != nil {
		t.Fatal(err)
	}
	checkState(t, eng2, want, "after the second attempt")
}

// TestSnapshotWaitsForTheLog: a snapshot shows writes that the log may not hold on disk yet. They are durable there before
// the snapshot gets its name.
func TestSnapshotWaitsForTheLog(t *testing.T) {
	old := syncEvery
	syncEvery = time.Hour // with sync=batch nothing else syncs the log
	t.Cleanup(func() { syncEvery = old })
	for _, always := range []bool{true, false} {
		dir := t.TempDir()
		var before atomic.Bool // the log was synced while no snapshot had its name
		eng := engine.New(1 << 30)
		st, err := Open(dir, always, eng, Hooks{Fatal: failOnFatal, ObserveFsync: func(time.Duration) {
			if im, err := readImage(dir); err == nil && len(im.names("snap-")) == 0 {
				before.Store(true)
			}
		}})
		if err != nil {
			t.Fatal(err)
		}
		eng.SetLog(st.Append)
		_, lsn := mustSubmit(t, eng, testOp{key: "k0", n: 20}, 1) // applied, and not waited for
		if _, err := st.Snapshot(); err != nil {
			t.Fatal(err)
		}
		if d := st.WAL.DurableLSN(); d < lsn || !before.Load() {
			t.Errorf("sync=always %t: the snapshot is done, the log durable up to %d of %d, synced before the snapshot: %t",
				always, d, lsn, before.Load())
		}
		closeStore(st)
	}
}

// TestRestartCountsTheLog: the log that an earlier run left behind the last snapshot counts for the next one, or a server
// that is restarted often enough would never take one.
func TestRestartCountsTheLog(t *testing.T) {
	dir := t.TempDir()
	behind := func(st *Store) int64 { return st.logged.Load() - st.snapAt.Load() }
	st, eng := mustOpen(t, dir, true)
	runRounds(t, st, eng, workload(8, 10), 1)
	if _, err := st.Snapshot(); err != nil {
		t.Fatal(err)
	}
	if n := behind(st); n != 0 {
		t.Fatalf("%d bytes behind a snapshot that is the last thing done", n)
	}
	runRounds(t, st, eng, workload(9, 10), 50)
	want := behind(st)
	closeStore(st)
	st, _ = mustOpen(t, dir, true)
	defer closeStore(st)
	if got := behind(st); got != want || want == 0 {
		t.Fatalf("%d bytes behind the snapshot after a restart, %d before it", got, want)
	}
}

// ---------------------------------------------------------------- the order of writes and syncs

// TestRotationSyncsTheOldSegmentFirst: recovery accepts a torn tail only in the newest segment, so the segment
// being left must be durable before a newer one is visible in the directory. With sync=always every batch is
// synced anyway; with sync=batch the last writes of the old segment are not.
func TestRotationSyncsTheOldSegmentFirst(t *testing.T) {
	dir := t.TempDir()
	var mu sync.Mutex
	var seen []string
	origSync := syncFile
	syncFile = func(f *os.File) error {
		segs, _ := listSegments(dir)
		mu.Lock()
		seen = append(seen, fmt.Sprintf("%s with %d segments in the directory", filepath.Base(f.Name()), len(segs)))
		mu.Unlock()
		return origSync(f)
	}
	defer func() { syncFile = origSync }()
	st, eng := mustOpen(t, dir, false)
	var last uint64
	for i := 0; i < 20; i++ {
		_, last = mustSubmit(t, eng, testOp{key: universe[i%len(universe)], n: 300}, byte(i+1))
	}
	st.WAL.WaitDurable(last)
	closeStore(st)
	mu.Lock()
	defer mu.Unlock()
	rotations := 0
	for _, s := range seen {
		if !strings.HasPrefix(s, "wal-") {
			continue
		}
		rotations++
		// The nth rotation leaves the nth segment, and only n segments exist when it is synced.
		if want := fmt.Sprintf("with %d segments in the directory", rotations); !strings.HasSuffix(s, want) {
			t.Fatalf("rotation %d: %q: the next segment was already in the directory", rotations, s)
		}
	}
	if rotations < 3 {
		t.Fatalf("%d rotations: %q", rotations, seen)
	}
}

// tornLog is a log whose newest batch b is on disk except for its trailer, and the state it recovers to.
func tornLog(t *testing.T, seed uint64) (torn diskImage, b batchInfo, want model) {
	t.Helper()
	dir := t.TempDir()
	runWorkload(t, dir, workload(seed, 12))
	torn = mustRead(t, dir)
	batches := parseBatches(t, torn)
	want = model{}
	for _, x := range batches[:len(batches)-1] {
		want.apply(x.recs)
	}
	b = batches[len(batches)-1]
	clear(torn[b.seg][b.end-trailerBytes:])
	return torn, b, want
}

// TestRecoveryMakesItsWorkDurableBeforeServing: what recovery has changed and what it has read are on disk when it
// returns, so a power loss after the server is ready can only keep a prefix of what the server itself writes;
// and a failed sync stops the start.
func TestRecoveryMakesItsWorkDurableBeforeServing(t *testing.T) {
	torn, b, _ := tornLog(t, 6)
	scratch := t.TempDir()
	mustWrite(t, scratch, torn)
	var synced []byte
	calls := 0
	origSync := syncFile
	syncFile = func(f *os.File) error {
		synced, _ = os.ReadFile(f.Name())
		calls++
		return origSync(f)
	}
	defer func() { syncFile = origSync }()
	w, _, _, err := recoverState(scratch, engine.New(1<<30))
	if err != nil {
		t.Fatal(err)
	}
	defer w.seg.Close()
	now, _ := os.ReadFile(w.seg.Name())
	if calls == 0 || !bytes.Equal(synced, now) {
		t.Fatalf("recovery returned after %d syncs, and the segment changed after the last one", calls)
	}
	if int64(len(now)) != SegmentBytes || !isZero(now[b.start:]) {
		t.Fatalf("the torn batch is still there, or the segment has %d bytes", len(now))
	}
	syncFile = func(*os.File) error { return errors.New("input/output error") }
	if _, _, _, err := recoverState(scratch, engine.New(1<<30)); err == nil {
		t.Fatal("recovery went on after a failed sync")
	}
}

// TestCrashDuringRecovery: a second crash while recovery removes a torn batch. The batch goes in one step, so no disk in
// between holds a part of it that the next recovery would take for damage; the segment is short until its space is
// reserved again, and the next recovery completes it.
func TestCrashDuringRecovery(t *testing.T) {
	torn, b, want := tornLog(t, 7)
	scratch := t.TempDir()
	var between []diskImage
	preallocMu.Lock()
	reserve := fallocate
	fallocate = func(fd int, mode uint32, off, length int64) error {
		between = append(between, mustRead(t, scratch))
		return reserve(fd, mode, off, length)
	}
	preallocMu.Unlock()
	defer func() {
		preallocMu.Lock()
		fallocate = reserve
		preallocMu.Unlock()
	}()
	images := []diskImage{torn}
	for i := 0; i < len(images); i++ { // the torn log, then the disk in the middle of its recovery
		between = nil
		eng, w, err := recoverImage(scratch, images[i])
		if err != nil {
			t.Fatalf("recovery %d: %v", i+1, err)
		}
		checkState(t, eng, want, fmt.Sprintf("recovery %d", i+1))
		if after := mustRead(t, scratch); w.segOff != b.start || int64(len(after[b.seg])) != SegmentBytes {
			t.Fatalf("recovery %d: the log goes on at %d of %d bytes, want %d of %d", i+1, w.segOff,
				len(after[b.seg]), b.start, SegmentBytes)
		}
		if len(between) != 1 {
			t.Fatalf("recovery %d reserved space %d times, want once", i+1, len(between))
		}
		if n := int64(len(between[0][b.seg])); n != b.start {
			t.Fatalf("recovery %d: %d bytes of the segment are left when its space is reserved, want %d", i+1, n, b.start)
		}
		if i == 0 {
			images = append(images, between[0])
		}
	}
}

// TestRecoveryOnAFullVolume: the volume refuses the space that recovery has given back with a torn batch. The server
// starts all the same, refuses writes, and takes them again, in the next segment, once there is room.
func TestRecoveryOnAFullVolume(t *testing.T) {
	torn, _, want := tornLog(t, 10)
	dir := t.TempDir()
	mustWrite(t, dir, torn)
	vol := newVolume(0)
	useVolume(t, vol)
	fastRetry(t)
	st, eng := openWith(t, dir, Hooks{})
	checkState(t, eng, want, "recovered")
	waitFor(t, "the volume to refuse the next segment", 5*time.Second, func() bool { return full(st.WAL) })
	if r := putN(eng, "k0", 10); r.res != engine.NoSpace {
		t.Fatalf("a PUT without room: result %d, want NoSpace", r.res)
	}
	vol.grow(2)
	var r putResult
	waitFor(t, "writes to resume", 5*time.Second, func() bool { r = putN(eng, "k0", 10); return r.res == engine.OK })
	mustBeDurable(t, st.WAL, r.lsn, "the first write after the volume has room")
	want["k0"] = modelEntry{want["k0"].ver + 1, []byte("kkkkkkkkkk"), true}
	closeStore(st)
	eng2, _, err := recoverImage(t.TempDir(), mustRead(t, dir))
	if err != nil {
		t.Fatal(err)
	}
	checkState(t, eng2, want, "after another restart")
}
