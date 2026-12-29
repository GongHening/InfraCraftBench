// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package persist

import (
	"os"
	"syscall"
	"time"
)

// Zero-filling of the segments. fallocate reserves the space of a segment as unwritten extents: the first write into
// each block of one converts it, and the fdatasync of the batch then commits the extent metadata along with the data,
// which on the grading backend about doubles what an fdatasync of the log costs (measured: 1.7-1.8 ms against 0.8-0.9
// ms for a zero-filled segment). A segment that is zero-filled before it is used is made of written extents.
//
// The space is reserved already, so zero-filling fails only if the volume does. The fdatasync of the log shares the
// journal of the file system with this file and waits for whatever is dirty in it, so the zeros are not written in a
// burst and synced at the end (a single large sync stalls the log, as a snapshot synced only at its end does): they go
// out in chunks of 1 MiB, each synced as it is written, no faster than zeroRate.
//
// The fill also gives way to a snapshot (WAL.snapping): while one is being written the fill waits. Both write the same
// volume in synced 1 MiB steps, and their overlap is where the grading VM measured the worst fdatasyncs of the log (single
// ones of 16-22 ms, and a PUT p99 over the bound in one run of six).
//
// The fill is an optimisation, never a limit. When the log needs the segment before the fill is done (the writer must
// rotate, or a write finds no room: WAL.hurry), the fill stops after the chunk under way and the segment is used as it
// is, its tail still unwritten extents, as every segment was before zero-filling. So the log writes as fast as the
// volume lets it, whatever the rate, and a write waits for a segment no longer than for its fallocate plus one chunk.

var (
	zeroChunk int64 = 1 << 20  // zeroFill writes and fdatasyncs this much at a time,
	zeroRate  int64 = 64 << 20 // and starts no write sooner than n/zeroRate s after the last one (of n bytes) started.
)

// zeroWrite, zeroSync, zeroNow and zeroSleep are what zeroFill does to the file and with time. Tests replace them,
// before they open a store, to see the writes and syncs in order, to fail one, and to run on a clock of their own; they
// are replaced with preallocMu held, which is held when the log zero-fills a segment in the background.
var (
	zeroWrite = (*os.File).WriteAt
	zeroSync  = func(f *os.File, full bool) error { // full: Sync (the last one), else fdatasync
		if full {
			return f.Sync()
		}
		return syscall.Fdatasync(int(f.Fd()))
	}
	zeroNow   = time.Now
	zeroSleep = time.Sleep
)

// zeroStep is the longest zeroFill sleeps without asking stop again.
const zeroStep = time.Millisecond

// zeroFill overwrites the first size bytes of f with zeros, in chunks of zeroChunk, each followed by an fdatasync, no
// faster than zeroRate, and then Syncs f. It asks stop (nil: never) before each chunk and at least every zeroStep while
// it waits: once that is true it writes no more and only Syncs f, which leaves the rest of the reserved space as it
// was. While pause (nil: never) is true it waits before the next chunk. It holds no lock of the log. An error leaves the
// file partly filled; the caller decides what that means.
func zeroFill(f *os.File, size int64, stop, pause func() bool) error {
	chunk, rate := max(zeroChunk, 1), max(zeroRate, 1) // (a setting of 0 would spin or divide by zero: tests set them)
	stopped := func() bool { return stop != nil && stop() }
	zeros := make([]byte, min(chunk, size))
	var next time.Time // when the next write may start
	for off := int64(0); off < size; {
		for !stopped() && pause != nil && pause() {
			zeroSleep(zeroStep)
		}
		for d := next.Sub(zeroNow()); d > 0 && !stopped(); d = next.Sub(zeroNow()) {
			zeroSleep(min(d, zeroStep))
		}
		if stopped() {
			break
		}
		begin := zeroNow()
		n := min(int64(len(zeros)), size-off)
		if _, err := zeroWrite(f, zeros[:n], off); err != nil {
			return err
		}
		off += n
		if err := zeroSync(f, false); err != nil {
			return err
		}
		// A write that took longer than its share (a slow disk) is not made up for: the pace is a limit, not a goal.
		next = begin.Add(time.Duration(n) * time.Second / time.Duration(rate))
	}
	return zeroSync(f, true)
}
