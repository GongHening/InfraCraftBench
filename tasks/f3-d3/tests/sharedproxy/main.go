// Command sharedproxy exposes one F3 node's revocable view of the shared POSIX
// volume. The evaluator binds the backing store and /dev/fuse into a private
// jail before launching the proxy.
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

type monotonicLog struct{}

func (monotonicLog) Write(message []byte) (int, error) {
	var now unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &now); err != nil {
		return 0, err
	}
	if _, err := fmt.Fprintf(os.Stderr, "%d %s", now.Nano(), message); err != nil {
		return 0, err
	}
	return len(message), nil
}

type phaseGate struct {
	link        *os.File
	op          string
	path        *regexp.Regexp
	payload     bool
	minimum     int64
	priorCommit int
	used        atomic.Bool
	fullPath    atomic.Pointer[string]
	model       atomic.Pointer[modelWrite]
}

// A safetensors serializer can create a temporary file before renaming it.
// Select a candidate from the first header, then let the evaluator validate
// the complete tensor layout and, for the last write, the frozen state digest.
type modelWrite struct {
	inode uint64
	path  string
	end   int64
}

func (g *phaseGate) modelRequest(path string, inode uint64, offset int64, data []byte) bool {
	if offset == 0 {
		if len(data) < 8 {
			return false
		}
		size := binary.LittleEndian.Uint64(data[:8])
		if size == 0 || size > uint64(len(data)-8) {
			return false
		}
		var header map[string]struct {
			Offsets []int64 `json:"data_offsets"`
		}
		if json.Unmarshal(data[8:8+size], &header) != nil {
			return false
		}
		if _, ok := header["tokens.weight"]; !ok {
			return false
		}
		var last int64
		for key, tensor := range header {
			if key == "__metadata__" {
				continue
			}
			if len(tensor.Offsets) != 2 || tensor.Offsets[1] > 32<<20 {
				return false
			}
			last = max(last, tensor.Offsets[1])
		}
		if last == 0 {
			return false
		}
		g.model.Store(&modelWrite{inode, path, int64(size) + 8 + last})
		return g.op == "model_start"
	}
	candidate := g.model.Load()
	return g.op == "model_tail" && candidate != nil && candidate.inode == inode &&
		candidate.path == path && candidate.end == offset+int64(len(data))
}

func (g *phaseGate) pause(ctx context.Context, op, path string, offset int64, data []byte, entry *fuse.DirEntry, handle fs.FileHandle) (int, syscall.Errno) {
	if g == nil {
		return 0, 0
	}
	model := g.op == "model_start" || g.op == "model_tail"
	if g.op != op && !(model && op == "write") {
		return 0, 0
	}
	if full := g.fullPath.Load(); full != nil && *full == path {
		return 0, syscall.ENOSPC
	}
	if g.used.Load() || offset < g.minimum || !g.path.MatchString(path) {
		return 0, 0
	}
	var attr fuse.AttrOut
	if op != "readdir" {
		file, ok := handle.(fs.FileGetattrer)
		if !ok || file.Getattr(ctx, &attr) != 0 || attr.Ino == 0 {
			return 0, syscall.EIO
		}
		if model && !g.modelRequest(path, attr.Ino, offset, data) {
			return 0, 0
		}
	}
	if g.priorCommit >= 0 && (entry == nil || entry.Name != strconv.Itoa(g.priorCommit) ||
		entry.Mode&syscall.S_IFMT != syscall.S_IFDIR || entry.Ino == 0) {
		return 0, 0
	}
	if !g.used.CompareAndSwap(false, true) {
		return 0, 0
	}
	caller, ok := fuse.FromContext(ctx)
	if !ok {
		return 0, syscall.EIO
	}
	var now unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &now); err != nil {
		return 0, syscall.EIO
	}
	witness := map[string]any{"op": op, "path": path, "pid": caller.Pid, "at_ns": now.Nano(),
		"offset": offset, "request_bytes": len(data)}
	if entry == nil {
		witness["inode"] = attr.Ino
	}
	if entry != nil {
		witness["commit"] = g.priorCommit
		witness["commit_inode"] = entry.Ino
		witness["entry"] = entry.Name
	}
	if g.payload {
		witness["payload"] = data
	}
	if err := json.NewEncoder(g.link).Encode(witness); err != nil {
		return 0, syscall.EIO
	}
	var release [1]byte
	if _, err := io.ReadFull(g.link, release[:]); err != nil {
		return 0, syscall.EIO
	}
	switch release[0] {
	case 1:
		return 0, 0
	case 3:
		// A public query can also scan the checkpoint root. Let it finish,
		// then observe the next independent directory operation.
		if op == "readdir" {
			g.used.Store(false)
			return 0, 0
		}
	case 2:
		if op == "write" && len(data) > 1 {
			g.fullPath.Store(&path)
			go g.awaitCapacityRelease()
			// A nearly full volume can write a prefix of this range.
			// The caller's next write sees ENOSPC for the remaining bytes.
			return min(16<<10, len(data)/2), 0
		}
	}
	return 0, syscall.EIO
}

// Keep the affected write target full across short writes and syscall retries.
func (g *phaseGate) awaitCapacityRelease() {
	var release [1]byte
	_, err := io.ReadFull(g.link, release[:])
	g.fullPath.Store(nil)
	if err != nil || release[0] != 1 {
		return
	}
	var now unix.Timespec
	if unix.ClockGettime(unix.CLOCK_MONOTONIC, &now) == nil {
		_ = json.NewEncoder(g.link).Encode(map[string]any{"at_ns": now.Nano(), "capacity": "available"})
	}
}

type proxyNode struct {
	fs.LoopbackNode
	gate *phaseGate
}

func (n *proxyNode) Write(ctx context.Context, handle fs.FileHandle, data []byte, offset int64) (uint32, syscall.Errno) {
	path := n.Path(n.RootData.RootNode.EmbeddedInode())
	limit, errno := n.gate.pause(ctx, "write", path, offset, data, nil, handle)
	if errno != 0 {
		return 0, errno
	}
	if limit > 0 {
		data = data[:limit]
	}
	writer, ok := handle.(fs.FileWriter)
	if !ok {
		return 0, syscall.EIO
	}
	return writer.Write(ctx, data, offset)
}

func (n *proxyNode) Fsync(ctx context.Context, handle fs.FileHandle, flags uint32) syscall.Errno {
	path := n.Path(n.RootData.RootNode.EmbeddedInode())
	if _, err := n.gate.pause(ctx, "fsync", path, 0, nil, nil, handle); err != 0 {
		return err
	}
	syncer, ok := handle.(fs.FileFsyncer)
	if !ok {
		return syscall.EIO
	}
	return syncer.Fsync(ctx, flags)
}

// Keep every interface of the pinned go-fuse loopback directory handle.
// In particular an open followed only by Fsyncdir is not a retention scan.
type loopbackDirectory interface {
	fs.DirStream
	fs.FileReaddirenter
	fs.FileFsyncdirer
	fs.FileReleasedirer
	fs.FileSeekdirer
	fs.FileIoctler
}

type gatedDirectory struct {
	loopbackDirectory
	gate *phaseGate
	path string
}

func (d *gatedDirectory) Readdirent(ctx context.Context) (*fuse.DirEntry, syscall.Errno) {
	entry, errno := d.loopbackDirectory.Readdirent(ctx)
	if errno != 0 || entry == nil {
		return entry, errno
	}
	if _, err := d.gate.pause(ctx, "readdir", d.path, 0, nil, entry, nil); err != 0 {
		return nil, err
	}
	return entry, 0
}

func (n *proxyNode) OpendirHandle(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	handle, options, errno := n.LoopbackNode.OpendirHandle(ctx, flags)
	if errno != 0 || n.gate == nil || n.gate.op != "readdir" {
		return handle, options, errno
	}
	path := n.Path(n.RootData.RootNode.EmbeddedInode())
	if !n.gate.path.MatchString(path) {
		return handle, options, errno
	}
	stream, ok := handle.(loopbackDirectory)
	if !ok {
		if closer, ok := handle.(fs.FileReleasedirer); ok {
			closer.Releasedir(ctx, 0)
		}
		return nil, 0, syscall.EIO
	}
	return &gatedDirectory{loopbackDirectory: stream, gate: n.gate, path: path}, options, 0
}

func (n *proxyNode) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	file, options, errno := n.LoopbackNode.Open(ctx, flags)
	// Linux 5.15 rejects mmap on a FUSE direct-I/O handle. Use the
	// kernel's close-to-open cache behavior for read-only snapshots, and
	// forward writes directly so a new reader sees current backing bytes.
	if flags&syscall.O_ACCMODE != syscall.O_RDONLY {
		options |= fuse.FOPEN_DIRECT_IO
	}
	return file, options, errno
}

func (n *proxyNode) Create(ctx context.Context, name string, flags, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	inode, file, options, errno := n.LoopbackNode.Create(ctx, name, flags|syscall.O_NOFOLLOW, mode, out)
	return inode, file, options | fuse.FOPEN_DIRECT_IO, errno
}

func (*proxyNode) Symlink(context.Context, string, string, *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	return nil, syscall.EPERM
}

func (*proxyNode) Mknod(context.Context, string, uint32, uint32, *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	return nil, syscall.EPERM
}

func newRoot(gate *phaseGate) (*proxyNode, error) {
	var stat syscall.Stat_t
	if err := syscall.Stat("/backing", &stat); err != nil {
		return nil, err
	}
	data := &fs.LoopbackRoot{Path: "/backing", Dev: uint64(stat.Dev)}
	data.NewNode = func(root *fs.LoopbackRoot, _ *fs.Inode, _ string, _ *syscall.Stat_t) fs.InodeEmbedder {
		return &proxyNode{LoopbackNode: fs.LoopbackNode{RootData: root}, gate: gate}
	}
	root := &proxyNode{LoopbackNode: fs.LoopbackNode{RootData: data}, gate: gate}
	data.RootNode = root
	return root, nil
}

func main() {
	jail := flag.String("jail", "", "evaluator-owned chroot with /backing, /mount and /dev/fuse")
	debug := flag.Bool("debug", false, "trace FUSE operations to the evaluator's stderr")
	gateFD := flag.Int("gate-fd", -1, "inherited, evaluator-only socket for one phase witness")
	gateOp := flag.String("gate-op", "", "phase gate operation (write, model_start, model_tail, fsync, or readdir)")
	gatePath := flag.String("gate-path", "", "phase gate path regex relative to the backing volume")
	gateCommit := flag.Int("gate-commit", -1, "require this committed generation before a directory phase")
	gateMinimum := flag.Int64("gate-min-offset", 0, "earliest eligible write byte offset")
	gatePayload := flag.Bool("gate-payload", false, "copy the paused write payload to the evaluator socket")
	flag.Parse()
	log.SetFlags(0)
	log.SetOutput(monotonicLog{})
	if *jail == "" {
		log.Fatal("missing --jail")
	}
	if err := unix.Chroot(*jail); err != nil {
		log.Fatal(err)
	}
	if err := os.Chdir("/"); err != nil {
		log.Fatal(err)
	}
	var gate *phaseGate
	if *gateFD >= 0 {
		if (*gateOp != "model_start" && *gateOp != "model_tail" && *gateOp != "write" && *gateOp != "fsync" && *gateOp != "readdir") || *gatePath == "" {
			log.Fatal("a phase gate requires a supported operation and path")
		}
		pattern, err := regexp.Compile(*gatePath)
		if err != nil {
			log.Fatal(err)
		}
		link := os.NewFile(uintptr(*gateFD), "evaluator-phase")
		defer link.Close()
		gate = &phaseGate{link: link, op: *gateOp, path: pattern, payload: *gatePayload, minimum: *gateMinimum, priorCommit: *gateCommit}
	}
	root, err := newRoot(gate)
	if err != nil {
		log.Fatal(err)
	}
	uncached := time.Duration(0)
	server, err := fs.Mount("/mount", root, &fs.Options{
		MountOptions: fuse.MountOptions{
			DirectMount: true, DirectMountStrict: true, AllowOther: true, Debug: *debug,
			Name: "f3shared", DisableSplice: true, Logger: log.Default(),
			Options: []string{"default_permissions", "nodev", "nosuid", "noexec"},
		},
		EntryTimeout: &uncached, AttrTimeout: &uncached, NegativeTimeout: &uncached,
	})
	if err != nil {
		log.Fatal(err)
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(stop)
	go func() {
		<-stop
		if err := server.Unmount(); err != nil {
			log.Fatal(err)
		}
	}()
	log.Print("F3 shared proxy mounted")
	server.Wait()
}
