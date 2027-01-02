// Command idfs is a FUSE loopback file system that models a disk with a
// volatile write cache, for crash and power-loss tests (spec §19.4, the role
// LazyFS plays in production; the P1a host has no root).
//
//	idfs --backing DIR --mount DIR --control SOCKET --token T [--quota-bytes N]
//
// Semantics:
//
//   - write(2) data stays in idfs's cache until fsync/fdatasync of that file;
//     reads see it. O_SYNC/O_DSYNC writes are durable when they return.
//
//   - Creating, renaming, removing, truncating and fallocating are durable
//     when they return.
//
//   - Every reply that carries attributes (lookup, getattr, statx, create, link, readdirplus) reports
//     the size a reader sees, not the flushed size of the backing file: the kernel takes its notion of
//     the file size, and with it the offset of an O_APPEND write, from whichever of them it saw last.
//
//   - A file has one identity however a process reached it, so the process that created a file and
//     the processes that open it later share one kernel inode, its size and its page cache.
//
//   - When the last name of a file is removed (unlink, or rename over it) its cache leaves the
//     table: the backing file system hands the inode number to the next file it creates, which
//     starts empty. Descriptors that are still open keep reading and writing what they hold, and
//     fstat, statx, ftruncate and changes of mode, owner and times on them go through the
//     descriptor. The whole size of such a file, flushed or not, counts against the quota while
//     a descriptor is open; after the last close its unsynced bytes are freed with
//     --reclaim-unlinked and otherwise stay on the books until the next crash.
//
//   - SEEK_DATA/SEEK_HOLE and the block count treat unflushed bytes as data, so a copy that
//     skips holes does not skip them.
//
//   - O_TMPFILE is declined (callers fall back to a named file): a nameless descriptor of the
//     backing file system would bypass the cache, the quota, the faults and the operation log.
//
//   - Limits: a cache remembers one path of a hard-linked file (when that name is removed a torn
//     crash drops the file's unsynced bytes instead of tearing them); fallocate modes that punch
//     or shift ranges act on the flushed bytes only; a descriptor whose file lost its name logs
//     under the old name; symlink, mknod and fallocate are not logged; an fsync that fails with an
//     injected EIO drops the unsynced bytes without telling the kernel, which may still serve them
//     from its page cache; the accounting walks every cache on each write that grows a file.
//
//   - POST /crash {"mode":"drop"|"torn","seed":N}: unsynced data is lost; with
//     "torn", a prefix (in write order) of each file's unsynced bytes survives.
//     Files without a name lose all of theirs and take no part in the torn draws.
//     Kill the processes first, and release a gate that holds a write.
//
//   - POST /eio {"op":"fsync"|"write","path_substr":"","duration_ms":N}:
//     matching calls fail with EIO for duration_ms; every failed fsync drops
//     that file's unsynced data (as Linux does), and fsync succeeds again once
//     the window has passed.
//
//   - POST /fill {"bytes":N}: reserve N bytes of the volume (the placeholder
//     file of a disk-full test); 0 frees it. Writes past the quota get ENOSPC.
//
//   - POST /space-error {"attempts":N,"duration_ms":M}: reject up to N growing
//     writes or allocations with ENOSPC for M ms. Two zeros clear the fault.
//     Writes within reserved space remain available.
//
//   - POST /flip {"count":N,"seed":S,"skip_tail_bytes":B,"nonzero_only":Z,"recent_bytes":R}:
//     flip one bit at N random positions of the backing files (call while the
//     processes are stopped); with R > 0 only among the R bytes written last,
//     wherever they are (for example the log records a recovery must replay).
//
//   - GET /stats: usage_bytes is the sum of the logical lengths of the regular files under the backing
//     directory; allocated_bytes is the sum of their allocated blocks (st_blocks*512, each inode
//     counted once however many hard links it has), the space the files occupy on disk. dirty_bytes
//     includes the unsynced bytes of removed files that are still counted; files counts the caches
//     of files that have a name. armed_seen counts matching operations through the first hit of
//     POST /arm. armed_at_ns gives its CLOCK_MONOTONIC timestamp, or zero before the hit.
//     POST /crash reports the same checkpoint evidence before clearing it.
//
//   - POST /block, POST /unblock, GET /block: stop the n-th matching operation without modelling
//     a power cut, and resume it (trace.go).
//
//   - POST /arm {"op":"fsync"|"rename"|"read"|"write","when":"before"|"after","nth":N}:
//     hold a matching operation for POST /crash. Reads and writes count FUSE requests.
//     An after checkpoint requires a successful operation and, for data, a nonempty transfer.
//
// Optional flags: --fusermount mounts through the setuid fusermount helper instead of mount(2)
// (for hosts without a user namespace); --oplog FILE appends every operation to FILE as JSON
// lines, with SHA-256 of successful writes when --log-write-hashes is set. --read-only mounts
// read-only; --reclaim-unlinked frees the unsynced bytes of an unlinked
// file when its last descriptor is closed, at once if none is open (without it they count against
// the quota until the next crash, as before).
//
// The control socket requires the bearer token; the system under test is
// never given it.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	gofs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

type rec struct {
	off  int64
	data []byte
}

// extent is one write, remembered for /flip's recent_bytes.
type extent struct {
	st  *fileState
	off int64
	n   int64
}

const recentWrites = 4096

// fileState is the volatile cache of one backing inode.
type fileState struct {
	flushMu     sync.Mutex // serializes fsync batches, synchronous writes and truncation
	mu          sync.Mutex
	ino         uint64 // backing inode number the cache was created for
	path        string
	recs        []rec
	dirty       int64 // bytes in recs
	size        int64 // logical size while recs exist
	backingSize int64
	inode       *gofs.Inode
	handles     map[*handle]struct{} // open descriptors; Release takes one out before closing it
	detached    bool                 // the file has no name any more: the cache is not in idfs.files
}

// discardLocked removes all older writes in [start, end). A later read, flush
// or torn crash must not replay them over bytes already durable on disk.
// Keep both sides of a split record in their original position in write order.
func (st *fileState) discardLocked(start, end int64) {
	if len(st.recs) == 0 || start >= end {
		return
	}
	keep := make([]rec, 0, len(st.recs))
	for _, r := range st.recs {
		stop := r.off + int64(len(r.data))
		lo, hi := max(start, r.off), min(end, stop)
		if lo >= hi {
			keep = append(keep, r)
			continue
		}
		if r.off < lo {
			keep = append(keep, rec{off: r.off, data: r.data[:lo-r.off]})
		}
		if hi < stop {
			keep = append(keep, rec{off: hi, data: r.data[hi-r.off:]})
		}
		st.dirty -= hi - lo
	}
	st.recs = keep
}

// Truncation and cache clipping are one operation. Wait for any batch that
// could recreate the old tail before taking mu, which the batch needs to finish.
func (st *fileState) truncate(size int64, apply func() error) error {
	st.flushMu.Lock()
	defer st.flushMu.Unlock()
	st.mu.Lock()
	defer st.mu.Unlock()
	if err := apply(); err != nil {
		return err
	}
	if size == 0 {
		st.recs, st.dirty = nil, 0
	} else {
		st.discardLocked(size, st.size)
	}
	st.size, st.backingSize = size, size
	return nil
}

func (st *fileState) isDetached() bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.detached
}

// anyDescriptor runs fn with a descriptor that is open on the file, if there is one. It is how a
// request without a file handle reaches a file that has no path any more.
func (st *fileState) anyDescriptor(fn func(fd int)) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	for h := range st.handles {
		fn(h.fd)
		return true
	}
	return false
}

type idfs struct {
	backing    string
	quota      int64
	mu         sync.Mutex
	files      map[uint64]*fileState
	orphans    map[*fileState]struct{} // caches of files without a name that still count (see detach)
	root       *gofs.Inode
	filler     int64
	spaceFault struct {
		remaining int
		until     time.Time
	}
	usage int64 // backing bytes (logical file lengths), refreshed
	alloc int64 // backing bytes allocated (st_blocks*512, each inode once), refreshed
	eio   struct {
		op, substr string
		until      time.Time
	}
	stats struct {
		writes, fsyncs, eios, enospc, crashes int64
	}
	recentMu sync.Mutex
	recent   []extent    // the last recentWrites writes, oldest first
	ioArmed  atomic.Bool // avoid taking f.mu on every read and write when no data checkpoint is armed
	arm      struct {
		op, substr string
		when       string // "before" (default) or "after" the operation
		nth, seen  int
		hit        bool
		hitPath    string
		hitNS      int64
		release    chan struct{}
	}
}

// checkpoint blocks the n-th armed operation until the next crash, so the
// grader can cut power exactly before it (LazyFS-style "crash before op").
// It reports whether the operation must be abandoned (the power was cut).
func (f *idfs) checkpoint(op, path, when string) bool {
	f.mu.Lock()
	armWhen := f.arm.when
	if armWhen == "" {
		armWhen = "before"
	}
	if f.arm.op != op || armWhen != when || f.arm.hit || !strings.Contains(path, f.arm.substr) {
		f.mu.Unlock()
		return false
	}
	f.arm.seen++
	if f.arm.seen < f.arm.nth {
		f.mu.Unlock()
		return false
	}
	f.arm.hit, f.arm.hitPath, f.arm.hitNS = true, path, monoNS()
	f.ioArmed.Store(false)
	ch := f.arm.release
	f.mu.Unlock()
	<-ch
	return true
}

var g *idfs

func newVolume(backing string, quota int64) *idfs {
	return &idfs{backing: backing, quota: quota, files: map[uint64]*fileState{}, orphans: map[*fileState]struct{}{}}
}

// state returns the cache of a backing inode, creating it when there is none.
func (f *idfs) state(ino uint64, path string, inode *gofs.Inode) *fileState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stateLocked(ino, path, inode)
}

func (f *idfs) stateLocked(ino uint64, path string, inode *gofs.Inode) *fileState {
	st := f.files[ino]
	if st == nil {
		st = &fileState{ino: ino, path: path, handles: map[*handle]struct{}{}}
		f.files[ino] = st
	}
	st.mu.Lock()
	if inode != nil {
		st.inode = inode
	}
	if path != "" {
		st.path = path
	}
	st.mu.Unlock()
	return st
}

// attach gives a newly opened descriptor its cache. A file that lost its last name while it was
// being opened must not be registered under its inode number, where the next file that the backing
// file system gives the number to would find the cache: the descriptor joins the cache the file
// already has (still in the table when detach has not run yet, remembered by the node afterwards)
// and gets one of its own only when the file never had any. detach takes the same lock after the
// backing unlink, so either this open sees the link count at zero or detach sees what it registered.
func (f *idfs) attach(h *handle, ino uint64, path string, inode *gofs.Inode, last *fileState) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var s syscall.Stat_t
	statErr := syscall.Fstat(h.fd, &s)
	var st *fileState
	switch {
	case statErr != nil || s.Nlink > 0:
		st = f.stateLocked(ino, path, inode)
	case f.files[ino] != nil:
		// The name is gone but detach has not run yet: the open descriptor keeps the inode, so this is
		// still the cache of the same file, and detach will take it out of the table.
		st = f.files[ino]
	case last != nil && last.ino == ino && last.isDetached():
		st = last // the cache the file had when it lost its name
		f.orphans[st] = struct{}{}
	default:
		st = &fileState{ino: ino, path: path, inode: inode, detached: true, handles: map[*handle]struct{}{}}
		f.orphans[st] = struct{}{}
	}
	st.mu.Lock()
	st.handles[h] = struct{}{}
	if statErr == nil && len(st.recs) == 0 {
		st.backingSize, st.size = s.Size, s.Size
	}
	st.mu.Unlock()
	h.st = st
}

// released forgets a descriptor that is about to be closed. The cache of a file without a name goes
// with its last descriptor; without --reclaim-unlinked its unsynced bytes stay on the books until
// the next crash, as they always did.
func (f *idfs) released(h *handle) {
	f.mu.Lock()
	st := h.st
	st.mu.Lock()
	delete(st.handles, h)
	gone := st.detached && len(st.handles) == 0 && (reclaimUnlinked || len(st.recs) == 0)
	if gone {
		st.recs, st.dirty = nil, 0
	}
	st.mu.Unlock()
	if gone {
		delete(f.orphans, st)
	}
	f.mu.Unlock()
}

// cached returns the cache of a backing inode, if it has one.
func (f *idfs) cached(ino uint64) *fileState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.files[ino]
}

// logicalSize replaces the flushed size in an attribute reply by the size a reader of the file
// sees, and makes the block count cover it: a file with fewer blocks than bytes looks sparse, and a
// copy that skips holes would skip the unflushed bytes.
func logicalSize(st *fileState, size, blocks *uint64) {
	if st == nil {
		return
	}
	st.mu.Lock()
	if len(st.recs) > 0 {
		*size = uint64(st.size)
		if need := (*size + 511) / 512; *blocks < need {
			*blocks = need
		}
	}
	st.mu.Unlock()
}

// detach ends the association between an inode number and its cache when the last name of the file
// is gone. The backing file system gives the number to the next file it creates; without this that
// file would start with the unsynced records and the size of the removed one. Descriptors that are
// still open keep the cache they hold, and it stays on the books while they are open. Once the
// last one is closed --reclaim-unlinked frees the unsynced bytes; without it they count against
// the quota until the next crash.
func (f *idfs) detach(ino uint64) {
	f.mu.Lock()
	if st := f.files[ino]; st != nil {
		delete(f.files, ino)
		st.mu.Lock()
		st.detached = true
		keep := len(st.handles) > 0 || (!reclaimUnlinked && len(st.recs) > 0)
		if !keep {
			st.recs, st.dirty = nil, 0
		}
		st.mu.Unlock()
		if keep {
			f.orphans[st] = struct{}{}
		}
	}
	f.mu.Unlock()
}

// moved keeps the paths of the caches current when a file, or a directory above files, gets another
// name: crash() reopens files by path and the operation log names them by it.
func (f *idfs) moved(from, to string, exchange bool) {
	below := func(path, base string) (string, bool) {
		if path == base || strings.HasPrefix(path, base+string(filepath.Separator)) {
			return path[len(base):], true
		}
		return "", false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, st := range f.files {
		st.mu.Lock()
		if rest, ok := below(st.path, from); ok {
			st.path = to + rest
		} else if rest, ok := below(st.path, to); ok && exchange {
			st.path = from + rest
		}
		st.mu.Unlock()
	}
}

// invalidate drops the kernel's cached pages of a file whose content changed behind its back. The
// node is the one the kernel knows now: the one recorded when the file was last opened, and the one
// registered under the file's path, which differ when the kernel forgot the file in between.
func (f *idfs) invalidate(inode *gofs.Inode, path string) {
	if inode != nil {
		inode.NotifyContent(0, 0)
	}
	rel, err := filepath.Rel(f.backing, path)
	if err != nil || f.root == nil || rel == "." || strings.HasPrefix(rel, "..") {
		return
	}
	at := f.root
	for _, name := range strings.Split(rel, string(filepath.Separator)) {
		if at = at.GetChild(name); at == nil {
			return
		}
	}
	if at != inode {
		at.NotifyContent(0, 0)
	}
}

func (f *idfs) noteWrite(st *fileState, off, n int64) {
	f.recentMu.Lock()
	if len(f.recent) >= 2*recentWrites {
		f.recent = append(f.recent[:0], f.recent[len(f.recent)-recentWrites:]...)
	}
	f.recent = append(f.recent, extent{st, off, n})
	f.recentMu.Unlock()
}

func (f *idfs) eioActive(op, path string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.eio.op == op && time.Now().Before(f.eio.until) && strings.Contains(path, f.eio.substr)
}

// The caller holds f.mu. Only requests for space consume a bounded fault.
func (f *idfs) rejectGrowthLocked() bool {
	if f.spaceFault.remaining <= 0 || !time.Now().Before(f.spaceFault.until) {
		return false
	}
	f.spaceFault.remaining--
	f.stats.enospc++
	return true
}

func (f *idfs) refreshUsage() {
	var total, alloc int64
	type ino struct{ dev, ino uint64 }
	seen := map[ino]bool{}
	filepath.WalkDir(f.backing, func(p string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			if info, err := d.Info(); err == nil {
				total += info.Size()
				if st, ok := info.Sys().(*syscall.Stat_t); ok {
					id := ino{uint64(st.Dev), uint64(st.Ino)}
					if !seen[id] { // a hard-linked inode occupies its blocks once
						seen[id] = true
						alloc += st.Blocks * 512
					}
				}
			}
		}
		return nil
	})
	f.mu.Lock()
	f.usage = total
	f.alloc = alloc
	f.mu.Unlock()
}

// extra is the dirty growth beyond the backing sizes, summed over files.
func (f *idfs) extraLocked() int64 {
	var e int64
	count := func(st *fileState, named bool) {
		st.mu.Lock()
		switch {
		case !named && len(st.handles) > 0:
			// A file without a name that is still open: the walk over the backing directory does
			// not see its flushed bytes any more, so all of it is counted here.
			if len(st.recs) > 0 {
				e += max(st.size, st.backingSize)
			} else {
				e += st.backingSize
			}
		case len(st.recs) > 0 && st.size > st.backingSize:
			e += st.size - st.backingSize
		}
		st.mu.Unlock()
	}
	for _, st := range f.files {
		count(st, true)
	}
	for st := range f.orphans {
		count(st, false)
	}
	return e
}

// node is a loopback node whose files go through the cache.
type node struct {
	gofs.LoopbackNode
	st atomic.Pointer[fileState] // the cache of the file last opened through this node
}

func newNode(root *gofs.LoopbackRoot, parent *gofs.Inode, name string, st *syscall.Stat_t) gofs.InodeEmbedder {
	return &node{LoopbackNode: gofs.LoopbackNode{RootData: root}}
}

// nameless returns the cache of the node's file when that file has no name left but is still open.
func (n *node) nameless() *fileState {
	st := n.st.Load()
	if st == nil {
		return nil
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.detached && len(st.handles) > 0 {
		return st
	}
	return nil
}

func (n *node) backingPath() string {
	return filepath.Join(n.RootData.Path, n.Path(n.Root()))
}

var _ = (gofs.NodeOpener)((*node)(nil))
var _ = (gofs.NodeRenamer)((*node)(nil))

func (n *node) Rename(ctx context.Context, name string, newParent gofs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	from := filepath.Join(n.backingPath(), name)
	if g.checkpoint("rename", from, "before") {
		return syscall.EIO // the power was cut before this rename
	}
	if pass(ctx, "rename", from, "before") {
		return syscall.EIO
	}
	var s, replaced syscall.Stat_t
	statErr := syscall.Lstat(from, &s)
	to, replacedErr := "", syscall.ENOENT
	if target, ok := newParent.(*node); ok {
		to = filepath.Join(target.backingPath(), newName)
		if err := syscall.Lstat(to, &replaced); err == nil {
			replacedErr = 0
		}
	}
	errno := n.LoopbackNode.Rename(ctx, name, newParent, newName, flags)
	if to != "" {
		record(ctx, "rename", from, errno, "to", volumePath(to), "ino", s.Ino)
	}
	if errno == 0 && statErr == nil && to != "" {
		if replacedErr == 0 && flags&unix.RENAME_EXCHANGE == 0 && replaced.Ino != s.Ino &&
			replaced.Mode&syscall.S_IFMT == syscall.S_IFREG && replaced.Nlink <= 1 {
			g.detach(replaced.Ino) // the file that had this name is gone
		}
		g.moved(from, to, flags&unix.RENAME_EXCHANGE != 0)
	}
	if errno == 0 && g.checkpoint("rename", from, "after") {
		return syscall.EIO // the power was cut right after this rename
	}
	if errno == 0 && pass(ctx, "rename", from, "after") {
		return syscall.EIO
	}
	return errno
}

var _ = (gofs.NodeMkdirer)((*node)(nil))
var _ = (gofs.NodeRmdirer)((*node)(nil))
var _ = (gofs.NodeUnlinker)((*node)(nil))
var _ = (gofs.NodeOpendirHandler)((*node)(nil))

func (n *node) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*gofs.Inode, syscall.Errno) {
	p := filepath.Join(n.backingPath(), name)
	if pass(ctx, "mkdir", p, "before") {
		return nil, syscall.EIO
	}
	inode, errno := n.LoopbackNode.Mkdir(ctx, name, mode, out)
	record(ctx, "mkdir", p, errno)
	if errno == 0 {
		pass(ctx, "mkdir", p, "after")
	}
	return inode, errno
}

func (n *node) Rmdir(ctx context.Context, name string) syscall.Errno {
	p := filepath.Join(n.backingPath(), name)
	if pass(ctx, "rmdir", p, "before") {
		return syscall.EIO
	}
	errno := n.LoopbackNode.Rmdir(ctx, name)
	record(ctx, "rmdir", p, errno)
	if errno == 0 {
		pass(ctx, "rmdir", p, "after")
	}
	return errno
}

func (n *node) Unlink(ctx context.Context, name string) syscall.Errno {
	p := filepath.Join(n.backingPath(), name)
	if pass(ctx, "unlink", p, "before") {
		return syscall.EIO
	}
	var s syscall.Stat_t
	statErr := syscall.Lstat(p, &s)
	errno := n.LoopbackNode.Unlink(ctx, name)
	record(ctx, "unlink", p, errno, "ino", s.Ino)
	if errno == 0 && statErr == nil && s.Nlink <= 1 {
		g.detach(s.Ino)
		if reclaimUnlinked {
			go g.refreshUsage()
		}
	}
	if errno == 0 {
		pass(ctx, "unlink", p, "after")
	}
	return errno
}

func (n *node) OpendirHandle(ctx context.Context, flags uint32) (gofs.FileHandle, uint32, syscall.Errno) {
	p := n.backingPath()
	if pass(ctx, "opendir", p, "before") {
		return nil, 0, syscall.EIO
	}
	fh, fuseFlags, errno := n.LoopbackNode.OpendirHandle(ctx, flags)
	record(ctx, "opendir", p, errno)
	if stream, ok := fh.(gofs.DirStream); ok && errno == 0 {
		_, canRead := fh.(gofs.FileReaddirenter)
		_, canSeek := fh.(gofs.FileSeekdirer)
		_, canRelease := fh.(gofs.FileReleasedirer)
		_, canSync := fh.(gofs.FileFsyncdirer)
		if canRead && canSeek && canRelease && canSync {
			fh = &dirHandle{DirStream: stream, node: n}
		}
	}
	return fh, fuseFlags, errno
}

// dirHandle logs and gates fsync(2) on a directory; every other call goes to the loopback stream.
type dirHandle struct {
	gofs.DirStream
	node *node // the directory may be renamed while it is open
}

var _ = (gofs.FileReaddirenter)((*dirHandle)(nil))
var _ = (gofs.FileSeekdirer)((*dirHandle)(nil))
var _ = (gofs.FileReleasedirer)((*dirHandle)(nil))
var _ = (gofs.FileFsyncdirer)((*dirHandle)(nil))

func (d *dirHandle) Readdirent(ctx context.Context) (*fuse.DirEntry, syscall.Errno) {
	return d.DirStream.(gofs.FileReaddirenter).Readdirent(ctx)
}

func (d *dirHandle) Seekdir(ctx context.Context, off uint64) syscall.Errno {
	return d.DirStream.(gofs.FileSeekdirer).Seekdir(ctx, off)
}

func (d *dirHandle) Releasedir(ctx context.Context, flags uint32) {
	d.DirStream.(gofs.FileReleasedirer).Releasedir(ctx, flags)
}

func (d *dirHandle) Fsyncdir(ctx context.Context, flags uint32) syscall.Errno {
	p := d.node.backingPath()
	if pass(ctx, "fsyncdir", p, "before") {
		return syscall.EIO
	}
	errno := d.DirStream.(gofs.FileFsyncdirer).Fsyncdir(ctx, flags)
	record(ctx, "fsyncdir", p, errno)
	if errno == 0 && pass(ctx, "fsyncdir", p, "after") {
		return syscall.EIO
	}
	return errno
}

var _ = (gofs.NodeCreater)((*node)(nil))
var _ = (gofs.NodeGetattrer)((*node)(nil))
var _ = (gofs.NodeSetattrer)((*node)(nil))

func (n *node) open(fd int, flags uint32, p string) *handle {
	h := &handle{fd: fd, sync: flags&(syscall.O_SYNC|syscall.O_DSYNC) != 0, id: handleSeq.Add(1)}
	g.attach(h, n.StableAttr().Ino, p, n.EmbeddedInode(), n.st.Load())
	n.st.Store(h.st)
	return h
}

var _ = (gofs.NodeTmpfiler)((*node)(nil))

// Tmpfile declines O_TMPFILE. The loopback would hand out a descriptor of the backing file system
// that bypasses the cache, the quota, the injected faults and the operation log; ENOSYS makes the
// kernel answer EOPNOTSUPP from then on, and callers fall back to a named file.
func (n *node) Tmpfile(ctx context.Context, flags uint32, mode uint32, out *fuse.EntryOut) (*gofs.Inode, gofs.FileHandle, uint32, syscall.Errno) {
	return nil, nil, 0, syscall.ENOSYS
}

// An O_TRUNC open of an existing file must join the same serialization as
// ftruncate. A failed open leaves all cached data intact.
func (f *idfs) openBacking(path string, flags int, mode uint32) (int, error) {
	if flags&syscall.O_TRUNC != 0 {
		var s syscall.Stat_t
		if syscall.Stat(path, &s) == nil && s.Mode&syscall.S_IFMT == syscall.S_IFREG {
			st := f.state(s.Ino, path, nil)
			var fd int
			err := st.truncate(0, func() error {
				var err error
				fd, err = syscall.Open(path, flags, mode)
				return err
			})
			return fd, err
		}
	}
	return syscall.Open(path, flags, mode)
}

func (n *node) Open(ctx context.Context, flags uint32) (gofs.FileHandle, uint32, syscall.Errno) {
	flags = flags &^ (syscall.O_APPEND | syscall.O_DIRECT | fuse.FMODE_EXEC)
	fd, err := g.openBacking(n.backingPath(), int(flags)|syscall.O_CLOEXEC, 0)
	if err != nil {
		record(ctx, "open", n.backingPath(), gofs.ToErrno(err), "flags", flags)
		return nil, 0, gofs.ToErrno(err)
	}
	h := n.open(fd, flags, n.backingPath())
	record(ctx, "open", n.backingPath(), 0, "h", h.id, "flags", flags, "ino", n.StableAttr().Ino)
	return h, 0, 0
}

func (n *node) Create(ctx context.Context, name string, flags uint32, mode uint32, out *fuse.EntryOut) (*gofs.Inode, gofs.FileHandle, uint32, syscall.Errno) {
	flags = flags &^ (syscall.O_APPEND | syscall.O_DIRECT)
	p := filepath.Join(n.backingPath(), name)
	if pass(ctx, "create", p, "before") {
		return nil, nil, 0, syscall.EIO
	}
	fd, err := g.openBacking(p, int(flags)|os.O_CREATE|syscall.O_CLOEXEC, mode)
	if err != nil {
		record(ctx, "create", p, gofs.ToErrno(err), "flags", flags)
		return nil, nil, 0, gofs.ToErrno(err)
	}
	var s syscall.Stat_t
	if err := syscall.Fstat(fd, &s); err != nil {
		syscall.Close(fd)
		return nil, nil, 0, gofs.ToErrno(err)
	}
	// The node gets the identity that a lookup of the name computes (the loopback derives part of it
	// from the birth time). With an identity of its own the creator would hold a second kernel inode
	// for the file, with its own size and page cache: its appends and those of every process that
	// opened the file by name would overwrite each other. The kernel holds the directory locked for
	// the whole request, so the name still denotes the file that was just opened.
	ch, errno := n.LoopbackNode.Lookup(ctx, name, out)
	if errno == 0 && out.Attr.Ino != s.Ino {
		errno = syscall.EIO
	}
	if errno != 0 {
		syscall.Close(fd)
		record(ctx, "create", p, errno, "flags", flags)
		return nil, nil, 0, errno
	}
	child := ch.Operations().(*node)
	h := child.open(fd, flags, p)
	logicalSize(h.st, &out.Attr.Size, &out.Attr.Blocks)
	record(ctx, "create", p, 0, "h", h.id, "flags", flags, "ino", s.Ino)
	pass(ctx, "create", p, "after")
	return ch, h, 0, 0
}

var _ = (gofs.NodeLinker)((*node)(nil))

// Link gives a file a second name; the reply carries the attributes of the file.
func (n *node) Link(ctx context.Context, target gofs.InodeEmbedder, name string, out *fuse.EntryOut) (*gofs.Inode, syscall.Errno) {
	inode, errno := n.LoopbackNode.Link(ctx, target, name, out)
	if from, ok := target.(*node); ok {
		record(ctx, "link", from.backingPath(), errno, "to", volumePath(filepath.Join(n.backingPath(), name)),
			"ino", from.StableAttr().Ino)
	}
	if errno == 0 && inode != nil {
		logicalSize(g.cached(inode.StableAttr().Ino), &out.Attr.Size, &out.Attr.Blocks)
	}
	return inode, errno
}

var _ = (gofs.NodeLookuper)((*node)(nil))

// Lookup reports the size a reader sees. The backing file holds only the flushed bytes, and the
// kernel takes the size of a looked-up file from this reply: with the backing size a second
// process that opens an unflushed file for appending would overwrite what the first one wrote.
func (n *node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*gofs.Inode, syscall.Errno) {
	inode, errno := n.LoopbackNode.Lookup(ctx, name, out)
	if errno != 0 || inode == nil {
		return inode, errno
	}
	logicalSize(g.cached(inode.StableAttr().Ino), &out.Attr.Size, &out.Attr.Blocks)
	return inode, errno
}

func (n *node) Getattr(ctx context.Context, f gofs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	// fstat(2) goes through the descriptor: the file may have been renamed or unlinked since it was opened.
	if h, ok := f.(*handle); ok {
		return h.Getattr(ctx, out)
	}
	if st := n.nameless(); st != nil {
		// The file has no path any more; any descriptor that is still open on it answers.
		var s syscall.Stat_t
		var err error
		if st.anyDescriptor(func(fd int) { err = syscall.Fstat(fd, &s) }) {
			if err != nil {
				return gofs.ToErrno(err)
			}
			out.FromStat(&s)
			logicalSize(st, &out.Size, &out.Blocks)
			return 0
		}
	}
	if errno := n.LoopbackNode.Getattr(ctx, nil, out); errno != 0 {
		return errno
	}
	logicalSize(g.cached(n.StableAttr().Ino), &out.Size, &out.Blocks)
	return 0
}

var _ = (gofs.NodeStatxer)((*node)(nil))

// Statx is what the kernel sends instead of GETATTR when the caller asks for more than the basic
// fields, as libuv, Rust's standard library and stat(1) do for the birth time. The kernel takes the
// file size from this reply exactly as it does from GETATTR.
func (n *node) Statx(ctx context.Context, f gofs.FileHandle, flags uint32, mask uint32, out *fuse.StatxOut) syscall.Errno {
	var x unix.Statx_t
	var st *fileState
	byDescriptor := func(fd int) error {
		return unix.Statx(fd, "", int(flags)|unix.AT_EMPTY_PATH, int(mask), &x)
	}
	if h, ok := f.(*handle); ok {
		if err := byDescriptor(h.fd); err != nil {
			return gofs.ToErrno(err)
		}
		st = h.st
	} else if orphan := n.nameless(); orphan != nil {
		// The kernel passes no handle for statx on a descriptor, and the file has no path any more.
		var err error
		if !orphan.anyDescriptor(func(fd int) { err = byDescriptor(fd) }) {
			return syscall.ENOENT
		}
		if err != nil {
			return gofs.ToErrno(err)
		}
		st = orphan
	} else {
		at := int(flags)
		if !n.IsRoot() {
			at |= unix.AT_SYMLINK_NOFOLLOW
		}
		if err := unix.Statx(unix.AT_FDCWD, n.backingPath(), at, int(mask), &x); err != nil {
			return gofs.ToErrno(err)
		}
		st = g.cached(n.StableAttr().Ino)
	}
	out.FromStatx(&x)
	logicalSize(st, &out.Size, &out.Blocks)
	return 0
}

func (n *node) Setattr(ctx context.Context, f gofs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if sz, ok := in.GetSize(); ok {
		// ftruncate goes through the descriptor and the descriptor's cache: the file may have been renamed
		// or unlinked since it was opened, and its inode number may belong to another file by now.
		var p string
		var err error
		if h, ok := f.(*handle); ok {
			p = h.path()
			err = h.st.truncate(int64(sz), func() error { return syscall.Ftruncate(h.fd, int64(sz)) })
		} else {
			p = n.backingPath()
			st := g.state(n.StableAttr().Ino, p, nil)
			err = st.truncate(int64(sz), func() error { return syscall.Truncate(p, int64(sz)) })
		}
		record(ctx, "truncate", p, gofs.ToErrno(err), "size", sz)
		if err != nil {
			return gofs.ToErrno(err)
		}
		in.Valid &^= fuse.FATTR_SIZE
	}
	errno := syscall.Errno(0)
	if in.Valid&^(fuse.FATTR_FH|fuse.FATTR_LOCKOWNER) != 0 {
		// Mode, owner and times of an open file are set through a descriptor too, when there is one
		// to use: its path is gone once the file has no name.
		byDescriptor := false
		if h, ok := f.(*handle); ok {
			errno, byDescriptor = setByDescriptor(h.fd, in), true
		} else if orphan := n.nameless(); orphan != nil {
			byDescriptor = orphan.anyDescriptor(func(fd int) { errno = setByDescriptor(fd, in) })
		}
		if !byDescriptor {
			errno = n.LoopbackNode.Setattr(ctx, nil, in, out)
		}
	}
	if errno == 0 {
		go g.refreshUsage()
		errno = n.Getattr(ctx, f, out)
	}
	return errno
}

// setByDescriptor applies the mode, owner and times of a SETATTR request (the size is handled by
// the caller) to an open file.
func setByDescriptor(fd int, in *fuse.SetAttrIn) syscall.Errno {
	if mode, ok := in.GetMode(); ok {
		if err := syscall.Fchmod(fd, mode); err != nil {
			return gofs.ToErrno(err)
		}
	}
	uid, uok := in.GetUID()
	gid, gok := in.GetGID()
	if uok || gok {
		owner, group := -1, -1
		if uok {
			owner = int(uid)
		}
		if gok {
			group = int(gid)
		}
		if err := syscall.Fchown(fd, owner, group); err != nil {
			return gofs.ToErrno(err)
		}
	}
	mtime, mok := in.GetMTime()
	atime, aok := in.GetATime()
	if mok || aok {
		ts := []unix.Timespec{{Nsec: unix.UTIME_OMIT}, {Nsec: unix.UTIME_OMIT}}
		var err error
		if aok {
			if ts[0], err = unix.TimeToTimespec(atime); err != nil {
				return gofs.ToErrno(err)
			}
		}
		if mok {
			if ts[1], err = unix.TimeToTimespec(mtime); err != nil {
				return gofs.ToErrno(err)
			}
		}
		if err := unix.UtimesNanoAt(fd, "", ts, unix.AT_EMPTY_PATH); err != nil {
			return gofs.ToErrno(err)
		}
	}
	return 0
}

// handle is an open file; its cache lives in the shared fileState.
type handle struct {
	fd   int
	st   *fileState
	sync bool
	id   int64       // links the open, read, write, fsync and release records of one open file
	read atomic.Bool // the first read of the handle has been logged
}

func (h *handle) path() string {
	h.st.mu.Lock()
	defer h.st.mu.Unlock()
	return h.st.path
}

var _ = (gofs.FileReader)((*handle)(nil))
var _ = (gofs.FileWriter)((*handle)(nil))
var _ = (gofs.FileFsyncer)((*handle)(nil))
var _ = (gofs.FileFlusher)((*handle)(nil))
var _ = (gofs.FileReleaser)((*handle)(nil))
var _ = (gofs.FileGetattrer)((*handle)(nil))
var _ = (gofs.FileAllocater)((*handle)(nil))
var _ = (gofs.FileLseeker)((*handle)(nil))

func (h *handle) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	throttle("read")
	if len(dest) > 0 && g.ioArmed.Load() && g.checkpoint("read", h.path(), "before") {
		return nil, syscall.EIO
	}
	if ops != nil && h.read.CompareAndSwap(false, true) {
		record(ctx, "read", h.path(), 0, "h", h.id)
	}
	result, errno := h.readData(dest, off)
	if errno == 0 && g.ioArmed.Load() && result.Size() > 0 && g.checkpoint("read", h.path(), "after") {
		result.Done()
		return nil, syscall.EIO
	}
	return result, errno
}

func (h *handle) readData(dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	h.st.mu.Lock()
	defer h.st.mu.Unlock()
	size := h.st.backingSize
	if len(h.st.recs) > 0 {
		size = h.st.size
	} else {
		var s syscall.Stat_t
		if syscall.Fstat(h.fd, &s) == nil {
			size = s.Size
		}
	}
	if off >= size {
		return fuse.ReadResultData(nil), 0
	}
	n := int64(len(dest))
	if off+n > size {
		n = size - off
	}
	buf := make([]byte, n)
	if _, err := syscall.Pread(h.fd, buf, off); err != nil {
		return nil, gofs.ToErrno(err)
	}
	for _, r := range h.st.recs {
		lo, hi := max(off, r.off), min(off+n, r.off+int64(len(r.data)))
		if lo < hi {
			copy(buf[lo-off:hi-off], r.data[lo-r.off:hi-r.off])
		}
	}
	return fuse.ReadResultData(buf), 0
}

func (h *handle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	p := h.path()
	if pass(ctx, "write", p, "before") {
		return 0, syscall.EIO
	}
	if len(data) > 0 && g.ioArmed.Load() && g.checkpoint("write", p, "before") {
		return 0, syscall.EIO
	}
	n, errno := h.write(ctx, data, off)
	if ops != nil {
		recordWrite(ctx, p, errno, h.id, off, data, n)
	}
	if errno == 0 && n > 0 && g.ioArmed.Load() && g.checkpoint("write", p, "after") {
		return 0, syscall.EIO
	}
	if errno == 0 && pass(ctx, "write", p, "after") {
		return 0, syscall.EIO
	}
	return n, errno
}

func (h *handle) write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	if g.eioActive("write", h.path()) {
		g.mu.Lock()
		g.stats.eios++
		g.mu.Unlock()
		return 0, syscall.EIO
	}
	h.st.mu.Lock()
	cur := h.st.size
	if len(h.st.recs) == 0 {
		cur = h.st.backingSize
	}
	grow := off + int64(len(data)) - cur
	h.st.mu.Unlock()
	if grow > 0 {
		g.mu.Lock() // extraLocked walks g.files, which state() changes under g.mu
		if g.rejectGrowthLocked() {
			g.mu.Unlock()
			return 0, syscall.ENOSPC
		}
		used := g.usage + g.filler + g.extraLocked()
		g.mu.Unlock()
		if used+grow > g.quota {
			g.mu.Lock()
			g.stats.enospc++
			g.mu.Unlock()
			return 0, syscall.ENOSPC
		}
	}
	g.mu.Lock()
	g.stats.writes++
	g.mu.Unlock()
	if h.sync {
		// An fsync may already be writing a snapshot of the old records.
		h.st.flushMu.Lock()
		defer h.st.flushMu.Unlock()
	}
	h.st.mu.Lock()
	defer h.st.mu.Unlock()
	if h.sync {
		n, err := syscall.Pwrite(h.fd, data, off)
		if err != nil {
			return 0, gofs.ToErrno(err)
		}
		end := off + int64(n)
		h.st.discardLocked(off, end)
		h.st.size = max(h.st.size, end)
		h.st.backingSize = max(h.st.backingSize, end)
		g.noteWrite(h.st, off, int64(n))
		return uint32(n), gofs.ToErrno(syscall.Fdatasync(h.fd))
	}
	if len(h.st.recs) == 0 {
		h.st.size = h.st.backingSize
	}
	h.st.recs = append(h.st.recs, rec{off: off, data: append([]byte(nil), data...)})
	h.st.dirty += int64(len(data))
	if off+int64(len(data)) > h.st.size {
		h.st.size = off + int64(len(data))
	}
	g.noteWrite(h.st, off, int64(len(data)))
	return uint32(len(data)), 0
}

func (h *handle) Fsync(ctx context.Context, flags uint32) syscall.Errno {
	p := h.path()
	if pass(ctx, "fsync", p, "before") {
		return syscall.EIO
	}
	errno := h.fsync(ctx, flags)
	record(ctx, "fsync", p, errno, "h", h.id, "datasync", flags&1 != 0)
	if errno == 0 && pass(ctx, "fsync", p, "after") {
		return syscall.EIO
	}
	return errno
}

func (h *handle) fsync(ctx context.Context, flags uint32) syscall.Errno {
	p := h.path()
	if g.checkpoint("fsync", p, "before") {
		return syscall.EIO // the power was cut before this fsync
	}
	g.mu.Lock()
	g.stats.fsyncs++
	g.mu.Unlock()
	if errno := h.flushCached(p); errno != 0 {
		return errno
	}
	if g.checkpoint("fsync", p, "after") {
		return syscall.EIO // the power was cut right after this fsync
	}
	return 0
}

func (h *handle) flushCached(p string) syscall.Errno {
	h.st.flushMu.Lock()
	defer h.st.flushMu.Unlock()
	if g.eioActive("fsync", p) {
		h.st.mu.Lock()
		h.st.recs, h.st.dirty, h.st.size = nil, 0, h.st.backingSize
		h.st.mu.Unlock()
		g.mu.Lock()
		g.stats.eios++
		g.mu.Unlock()
		return syscall.EIO
	}
	// Apply the records cached so far without holding the lock, so that
	// concurrent writes keep landing in the cache, as with a real page cache.
	h.st.mu.Lock()
	batch := h.st.recs
	h.st.mu.Unlock()
	var end int64
	for _, r := range batch {
		if _, err := syscall.Pwrite(h.fd, r.data, r.off); err != nil {
			return gofs.ToErrno(err)
		}
		end = max(end, r.off+int64(len(r.data)))
	}
	err := syscall.Fsync(h.fd)
	h.st.mu.Lock()
	if len(h.st.recs) >= len(batch) {
		var n int64
		for _, r := range batch {
			n += int64(len(r.data))
		}
		h.st.recs = h.st.recs[len(batch):]
		h.st.dirty -= n
	} else {
		h.st.recs, h.st.dirty = nil, 0 // a crash dropped them meanwhile
	}
	if end > h.st.backingSize {
		h.st.backingSize = end
	}
	if len(h.st.recs) == 0 {
		h.st.size = h.st.backingSize
	}
	h.st.mu.Unlock()
	return gofs.ToErrno(err)
}

// applyLocked writes cached records to the backing file; limit < 0 means all
// bytes, otherwise only the first limit bytes in write order (a torn write).
func (st *fileState) applyLocked(fd int, limit int64) syscall.Errno {
	written := int64(0)
	for _, r := range st.recs {
		d := r.data
		if limit >= 0 {
			if written >= limit {
				break
			}
			if written+int64(len(d)) > limit {
				d = d[:limit-written]
			}
		}
		if _, err := syscall.Pwrite(fd, d, r.off); err != nil {
			return gofs.ToErrno(err)
		}
		written += int64(len(d))
		if end := r.off + int64(len(d)); end > st.backingSize {
			st.backingSize = end
		}
	}
	st.recs, st.dirty = nil, 0
	st.size = st.backingSize
	return 0
}

func (h *handle) Flush(ctx context.Context) syscall.Errno { return 0 }

func (h *handle) Release(ctx context.Context) syscall.Errno {
	record(ctx, "release", h.path(), 0, "h", h.id)
	g.released(h) // before the close: nothing may pick this descriptor once its number can be reused
	syscall.Close(h.fd)
	return 0
}

func (h *handle) Getattr(ctx context.Context, out *fuse.AttrOut) syscall.Errno {
	var s syscall.Stat_t
	if err := syscall.Fstat(h.fd, &s); err != nil {
		return gofs.ToErrno(err)
	}
	out.FromStat(&s)
	logicalSize(h.st, &out.Size, &out.Blocks)
	return 0
}

func (h *handle) Allocate(ctx context.Context, off uint64, sz uint64, mode uint32) syscall.Errno {
	g.mu.Lock()
	if g.rejectGrowthLocked() {
		g.mu.Unlock()
		return syscall.ENOSPC
	}
	used := g.usage + g.filler + g.extraLocked()
	g.mu.Unlock()
	if used+int64(sz) > g.quota {
		return syscall.ENOSPC
	}
	if err := syscall.Fallocate(h.fd, mode, int64(off), int64(sz)); err != nil {
		return gofs.ToErrno(err)
	}
	h.st.mu.Lock()
	var s syscall.Stat_t
	if syscall.Fstat(h.fd, &s) == nil {
		h.st.backingSize = s.Size
		if len(h.st.recs) == 0 || h.st.size < s.Size {
			h.st.size = s.Size
		}
	}
	h.st.mu.Unlock()
	go g.refreshUsage()
	return 0
}

// Lseek answers SEEK_DATA and SEEK_HOLE (the kernel resolves the other kinds itself). Unflushed
// records are data the backing file does not have yet; while there are any, the whole file counts
// as data up to its logical size.
func (h *handle) Lseek(ctx context.Context, off uint64, whence uint32) (uint64, syscall.Errno) {
	h.st.mu.Lock()
	cached, size := len(h.st.recs) > 0, h.st.size
	h.st.mu.Unlock()
	if cached {
		if int64(off) >= size {
			return 0, syscall.ENXIO
		}
		if whence == unix.SEEK_DATA {
			return off, 0
		}
		return uint64(size), 0
	}
	n, err := syscall.Seek(h.fd, int64(off), int(whence))
	return uint64(n), gofs.ToErrno(err)
}

// ---------------------------------------------------------------- control

func (f *idfs) crash(mode string, seed uint64) map[string]any {
	rng := rand.New(rand.NewPCG(seed, 0xc4a5))
	f.mu.Lock()
	hit, hitPath := f.arm.hit, f.arm.hitPath
	seen, hitNS := f.arm.seen, f.arm.hitNS
	release := f.arm.release
	f.arm.op, f.arm.release, f.arm.hit = "", nil, false
	f.arm.seen, f.arm.hitPath, f.arm.hitNS = 0, "", 0
	f.ioArmed.Store(false)
	type entry struct {
		path string
		*fileState
	}
	states := make([]entry, 0, len(f.files))
	for _, st := range f.files {
		st.mu.Lock()
		states = append(states, entry{st.path, st})
		st.mu.Unlock()
	}
	dropped, kept := int64(0), int64(0)
	for st := range f.orphans {
		// A file without a name does not survive a power cut, and its path may name another file by now.
		st.mu.Lock()
		dropped += st.dirty
		st.recs, st.dirty, st.size = nil, 0, st.backingSize
		open := len(st.handles) > 0
		st.mu.Unlock()
		if !open {
			delete(f.orphans, st)
		}
	}
	f.stats.crashes++
	f.mu.Unlock()
	sort.Slice(states, func(i, j int) bool { return states[i].path < states[j].path })
	for _, st := range states {
		// A flush in flight must finish before the cut changes its batch.
		// Never wait for flushMu under f.mu or while holding a checkpoint.
		st.flushMu.Lock()
		st.mu.Lock()
		if len(st.recs) > 0 {
			limit := int64(0)
			if mode == "torn" {
				limit = rng.Int64N(st.dirty + 1)
			}
			fd, err := syscall.Open(st.path, syscall.O_WRONLY|syscall.O_CLOEXEC, 0)
			var opened syscall.Stat_t
			if err == nil && (syscall.Fstat(fd, &opened) != nil || opened.Ino != st.ino) {
				syscall.Close(fd)
				err = syscall.ESTALE // the path names another file by now
			}
			if err == nil {
				before := st.dirty
				st.applyLocked(fd, limit)
				syscall.Close(fd)
				kept += limit
				dropped += before - limit
			} else {
				dropped += st.dirty
				st.recs, st.dirty, st.size = nil, 0, st.backingSize
			}
		}
		var s syscall.Stat_t
		if syscall.Stat(st.path, &s) == nil && s.Ino == st.ino {
			st.backingSize, st.size = s.Size, s.Size
		}
		st.mu.Unlock()
		st.flushMu.Unlock()
	}
	if release != nil {
		close(release) // blocked operations now fail with EIO; their data is already gone
	}
	// Invalidation can wait for a read or write holding a page locked.
	f.invalidateAll()
	f.refreshUsage()
	return map[string]any{"mode": mode, "dropped_bytes": dropped, "torn_kept_bytes": kept, "armed_hit": hit,
		"armed_path": hitPath, "armed_seen": seen, "armed_at_ns": hitNS}
}

// invalidateAll drops the kernel's cached pages of every file that has a cache.
func (f *idfs) invalidateAll() {
	type target struct {
		inode *gofs.Inode
		path  string
	}
	f.mu.Lock()
	targets := make([]target, 0, len(f.files))
	for _, st := range f.files {
		st.mu.Lock()
		targets = append(targets, target{st.inode, st.path})
		st.mu.Unlock()
	}
	f.mu.Unlock()
	for _, t := range targets {
		f.invalidate(t.inode, t.path)
	}
}

func (f *idfs) flip(count int, seed uint64, skipTail int64, nonzero bool) []map[string]any {
	type cand struct {
		path string
		size int64
	}
	var files []cand
	var total int64
	filepath.WalkDir(f.backing, func(p string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			if info, err := d.Info(); err == nil && info.Size() > skipTail {
				files = append(files, cand{p, info.Size() - skipTail})
				total += info.Size() - skipTail
			}
		}
		return nil
	})
	sort.Slice(files, func(i, j int) bool { return files[i].path < files[j].path })
	rng := rand.New(rand.NewPCG(seed, 0xf11b))
	var out []map[string]any
	for i, tries := 0, 0; i < count && total > 0 && tries < 100000; tries++ {
		x := rng.Int64N(total)
		for _, c := range files {
			if x < c.size {
				fd, err := syscall.Open(c.path, syscall.O_RDWR|syscall.O_CLOEXEC, 0)
				if err != nil {
					break
				}
				b := make([]byte, 1)
				syscall.Pread(fd, b, x)
				if nonzero && b[0] == 0 {
					// Only content: zero bytes are usually preallocated or unused space.
					syscall.Close(fd)
					break
				}
				i++
				bit := byte(1) << rng.UintN(8)
				b[0] ^= bit
				syscall.Pwrite(fd, b, x)
				syscall.Fsync(fd)
				syscall.Close(fd)
				rel, _ := filepath.Rel(f.backing, c.path)
				out = append(out, map[string]any{"file": rel, "offset": x, "bit": bit})
				break
			}
			x -= c.size
		}
	}
	f.invalidateAll()
	return out
}

// flipRecent flips one bit at count random positions among the last `recent`
// bytes written (newest writes first; a write that straddles the limit
// contributes its last bytes).
func (f *idfs) flipRecent(count int, seed uint64, recent int64, nonzero bool) []map[string]any {
	f.recentMu.Lock()
	var pool []extent
	var total int64
	for i := len(f.recent) - 1; i >= 0 && total < recent; i-- {
		e := f.recent[i]
		if take := min(e.n, recent-total); take < e.n {
			e.off, e.n = e.off+e.n-take, take
		}
		pool = append(pool, e)
		total += e.n
	}
	f.recentMu.Unlock()
	rng := rand.New(rand.NewPCG(seed, 0xf11c))
	var out []map[string]any
	for i, tries := 0, 0; i < count && total > 0 && tries < 100000; tries++ {
		x := rng.Int64N(total)
		for _, e := range pool {
			if x >= e.n {
				x -= e.n
				continue
			}
			e.st.mu.Lock()
			path, ino, detached := e.st.path, e.st.ino, e.st.detached
			e.st.mu.Unlock()
			if detached {
				break // the file is gone; its path may name another file
			}
			fd, err := syscall.Open(path, syscall.O_RDWR|syscall.O_CLOEXEC, 0)
			if err != nil {
				break
			}
			var opened syscall.Stat_t
			if syscall.Fstat(fd, &opened) != nil || opened.Ino != ino {
				syscall.Close(fd)
				break
			}
			b := make([]byte, 1)
			if n, _ := syscall.Pread(fd, b, e.off+x); n != 1 || (nonzero && b[0] == 0) {
				syscall.Close(fd)
				break
			}
			i++
			bit := byte(1) << rng.UintN(8)
			b[0] ^= bit
			syscall.Pwrite(fd, b, e.off+x)
			syscall.Fsync(fd)
			syscall.Close(fd)
			rel, _ := filepath.Rel(f.backing, path)
			out = append(out, map[string]any{"file": rel, "offset": e.off + x, "bit": bit, "recent": true})
			break
		}
	}
	f.invalidateAll()
	return out
}

func (f *idfs) control(sock, token string) {
	os.Remove(sock)
	ln, err := net.Listen("unix", sock)
	if err != nil {
		log.Fatal(err)
	}
	os.Chmod(sock, 0o600)
	http.Serve(ln, f.controlHandler(token))
}

func (f *idfs) controlHandler(token string) http.Handler {
	mux := http.NewServeMux()
	auth := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+token {
				http.Error(w, "unauthorized", 401)
				return
			}
			h(w, r)
		}
	}
	reply := func(w http.ResponseWriter, v any) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(v)
	}
	registerGate(mux, auth, reply)
	mux.HandleFunc("POST /crash", auth(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Mode string `json:"mode"`
			Seed uint64 `json:"seed"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		if req.Mode != "torn" {
			req.Mode = "drop"
		}
		reply(w, f.crash(req.Mode, req.Seed))
	}))
	mux.HandleFunc("POST /eio", auth(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Op         string `json:"op"`
			PathSubstr string `json:"path_substr"`
			DurationMs int64  `json:"duration_ms"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		f.eio.op, f.eio.substr = req.Op, req.PathSubstr
		f.eio.until = time.Now().Add(time.Duration(req.DurationMs) * time.Millisecond)
		f.mu.Unlock()
		reply(w, map[string]any{"op": req.Op, "until_ms": req.DurationMs})
	}))
	mux.HandleFunc("POST /arm", auth(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Op         string `json:"op"`
			Nth        int    `json:"nth"`
			PathSubstr string `json:"path_substr"`
			When       string `json:"when"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		if f.arm.release != nil {
			close(f.arm.release)
		}
		f.arm.op, f.arm.substr, f.arm.nth, f.arm.seen = req.Op, req.PathSubstr, max(1, req.Nth), 0
		f.arm.when = req.When
		f.arm.hit, f.arm.hitPath, f.arm.hitNS, f.arm.release = false, "", 0, make(chan struct{})
		f.ioArmed.Store(req.Op == "read" || req.Op == "write")
		f.mu.Unlock()
		reply(w, map[string]any{"armed": req.Op, "nth": req.Nth})
	}))
	mux.HandleFunc("POST /space-error", auth(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Attempts   int `json:"attempts"`
			DurationMs int `json:"duration_ms"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil ||
			req.Attempts < 0 || req.Attempts > 1024 || req.DurationMs < 0 || req.DurationMs > 60000 ||
			(req.Attempts == 0) != (req.DurationMs == 0) {
			http.Error(w, "bounded fault requires attempts and duration_ms, both positive or both zero", 400)
			return
		}
		f.mu.Lock()
		f.spaceFault.remaining = req.Attempts
		f.spaceFault.until = time.Now().Add(time.Duration(req.DurationMs) * time.Millisecond)
		f.mu.Unlock()
		reply(w, map[string]any{"attempts": req.Attempts, "duration_ms": req.DurationMs})
	}))
	mux.HandleFunc("POST /fill", auth(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Bytes int64 `json:"bytes"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		f.refreshUsage()
		f.mu.Lock()
		if req.Bytes < 0 { // fill everything that is left
			req.Bytes = max(0, f.quota-f.usage)
		}
		f.filler = req.Bytes
		f.mu.Unlock()
		reply(w, map[string]any{"filler": req.Bytes})
	}))
	mux.HandleFunc("POST /flip", auth(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Count    int    `json:"count"`
			Seed     uint64 `json:"seed"`
			SkipTail int64  `json:"skip_tail_bytes"`
			Nonzero  bool   `json:"nonzero_only"`
			Recent   int64  `json:"recent_bytes"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		if req.Recent > 0 {
			reply(w, map[string]any{"flipped": f.flipRecent(req.Count, req.Seed, req.Recent, req.Nonzero)})
			return
		}
		reply(w, map[string]any{"flipped": f.flip(req.Count, req.Seed, req.SkipTail, req.Nonzero)})
	}))
	mux.HandleFunc("GET /stats", auth(func(w http.ResponseWriter, r *http.Request) {
		f.refreshUsage()
		f.mu.Lock()
		var dirty int64
		for _, st := range f.files {
			st.mu.Lock()
			dirty += st.dirty
			st.mu.Unlock()
		}
		for st := range f.orphans {
			st.mu.Lock()
			dirty += st.dirty
			st.mu.Unlock()
		}
		out := map[string]any{"usage_bytes": f.usage, "allocated_bytes": f.alloc, "filler_bytes": f.filler, "quota_bytes": f.quota,
			"dirty_bytes": dirty, "files": len(f.files), "writes": f.stats.writes, "fsyncs": f.stats.fsyncs,
			"eio": f.stats.eios, "enospc": f.stats.enospc, "crashes": f.stats.crashes,
			"armed": f.arm.op, "armed_hit": f.arm.hit, "armed_path": f.arm.hitPath,
			"armed_seen": f.arm.seen, "armed_at_ns": f.arm.hitNS}
		f.mu.Unlock()
		reply(w, out)
	}))
	return mux
}

func main() {
	backing := flag.String("backing", "", "backing directory")
	mount := flag.String("mount", "", "mount point")
	sock := flag.String("control", "", "control unix socket")
	token := flag.String("token", "", "control bearer token")
	quota := flag.Int64("quota-bytes", 16<<30, "volume size")
	allowOther := flag.Bool("allow-other", false, "let other users (the node's uid 1000 services) use the mount; needs root")
	fusermount := flag.Bool("fusermount", false, "mount through the setuid fusermount helper instead of mount(2)")
	oplogPath := flag.String("oplog", "", "append every operation to this file as JSON lines")
	logWriteHashes := flag.Bool("log-write-hashes", false, "include SHA-256 of successful writes in the operation log")
	readOnly := flag.Bool("read-only", false, "mount read-only")
	flag.BoolVar(&reclaimUnlinked, "reclaim-unlinked", false, "stop counting the unsynced bytes of an unlinked file once no descriptor is open on it")
	flag.Parse()
	if *oplogPath != "" {
		file, err := os.OpenFile(*oplogPath, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
		if err != nil {
			log.Fatalf("oplog: %v", err)
		}
		ops = &opLog{file: file, writeHashes: *logWriteHashes}
	}
	g = newVolume(*backing, *quota)
	g.refreshUsage()
	root, err := gofs.NewLoopbackRoot(*backing)
	if err != nil {
		log.Fatal(err)
	}
	lr := root.(*gofs.LoopbackNode).RootData
	lr.NewNode = newNode
	rootNode := &node{LoopbackNode: gofs.LoopbackNode{RootData: lr}}
	lr.RootNode = rootNode
	zero := time.Duration(0)
	var mountFlags []string
	if *readOnly {
		mountFlags = append(mountFlags, "ro")
	}
	srv, err := gofs.Mount(*mount, rootNode, &gofs.Options{
		MountOptions: fuse.MountOptions{DirectMount: !*fusermount, DirectMountStrict: !*fusermount, FsName: "idfs", Name: "idfs",
			MaxWrite: 1 << 20, AllowOther: *allowOther, Options: mountFlags},
		AttrTimeout: &zero, EntryTimeout: &zero, NegativeTimeout: &zero,
	})
	if err != nil {
		log.Fatalf("mount: %v", err)
	}
	g.root = rootNode.EmbeddedInode()
	go g.control(*sock, *token)
	go func() {
		for range time.Tick(time.Second) {
			g.refreshUsage()
		}
	}()
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sig
		srv.Unmount()
	}()
	fmt.Fprintf(os.Stderr, "idfs: %s -> %s mounted\n", *backing, *mount)
	srv.Wait()
}
