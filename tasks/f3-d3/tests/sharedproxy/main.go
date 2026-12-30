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
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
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

// phaseGate holds one operation of its kind back until the evaluator answers.
//
// The requests of write, model_tail and fsync are held before they take effect.
// The replies of renamed and changed are held after the change took effect:
// renamed is a rename to a matching path, changed is any unlink, rmdir or
// rename of a matching path in a job directory that already holds the committed
// generation commit.
type phaseGate struct {
	link     *os.File
	op       string
	path     *regexp.Regexp
	payload  bool
	minimum  int64
	commit   int
	used     atomic.Bool
	fullPath atomic.Pointer[string]
	model    atomic.Pointer[modelWrite]
}

// A safetensors serializer can create a temporary file before renaming it.
// Select a candidate from the first header, then let the evaluator validate
// the complete tensor layout and the frozen state digest at the last write.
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
		return false
	}
	candidate := g.model.Load()
	return candidate != nil && candidate.inode == inode &&
		candidate.path == path && candidate.end == offset+int64(len(data))
}

// hold reports the operation to the evaluator and waits for its one-byte answer.
func (g *phaseGate) hold(ctx context.Context, witness map[string]any) (byte, syscall.Errno) {
	caller, ok := fuse.FromContext(ctx)
	if !ok {
		return 0, syscall.EIO
	}
	var now unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &now); err != nil {
		return 0, syscall.EIO
	}
	witness["pid"] = caller.Pid
	witness["at_ns"] = now.Nano()
	if err := json.NewEncoder(g.link).Encode(witness); err != nil {
		return 0, syscall.EIO
	}
	var answer [1]byte
	if _, err := io.ReadFull(g.link, answer[:]); err != nil {
		return 0, syscall.EIO
	}
	return answer[0], 0
}

// pause handles a data request. A positive limit asks the caller to shorten the write.
func (g *phaseGate) pause(ctx context.Context, op, path string, offset int64, data []byte, handle fs.FileHandle) (int, syscall.Errno) {
	model := g.op == "model_tail"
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
	file, ok := handle.(fs.FileGetattrer)
	if !ok || file.Getattr(ctx, &attr) != 0 || attr.Ino == 0 {
		return 0, syscall.EIO
	}
	if model && !g.modelRequest(path, attr.Ino, offset, data) {
		return 0, 0
	}
	if !g.used.CompareAndSwap(false, true) {
		return 0, 0
	}
	witness := map[string]any{"op": op, "path": path, "offset": offset, "request_bytes": len(data), "inode": attr.Ino}
	if g.payload {
		witness["payload"] = data
	}
	answer, errno := g.hold(ctx, witness)
	if errno != 0 {
		return 0, errno
	}
	switch answer {
	case 1:
		return 0, 0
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

// awaits tells before a change of the namespace whether its reply will be held.
func (g *phaseGate) awaits(backing, op, source, target string) bool {
	subject := source
	if g.op == "renamed" {
		subject = target
	} else if g.op != "changed" {
		return false
	}
	if g.op == "renamed" && op != "rename" || g.used.Load() || !g.path.MatchString(subject) {
		return false
	}
	if g.commit < 0 {
		return true
	}
	parts := strings.SplitN(subject, "/", 3)
	if len(parts) != 3 {
		return false
	}
	var stat syscall.Stat_t
	err := syscall.Lstat(filepath.Join(backing, parts[0], parts[1], strconv.Itoa(g.commit)), &stat)
	return err == nil && stat.Mode&syscall.S_IFMT == syscall.S_IFDIR
}

type proxyNode struct {
	fs.LoopbackNode
	gates []*phaseGate
}

// change performs a change of the namespace and holds its reply where a gate waits for it.
func (n *proxyNode) change(ctx context.Context, op, source, target string, perform func() syscall.Errno) syscall.Errno {
	var waiting []*phaseGate
	for _, gate := range n.gates {
		if gate.awaits(n.RootData.Path, op, source, target) {
			waiting = append(waiting, gate)
		}
	}
	if errno := perform(); errno != 0 {
		return errno
	}
	for _, gate := range waiting {
		if !gate.used.CompareAndSwap(false, true) {
			continue
		}
		witness := map[string]any{"op": op, "source": source, "path": target}
		var stat syscall.Stat_t
		if op == "rename" && syscall.Lstat(filepath.Join(n.RootData.Path, target), &stat) == nil {
			witness["inode"] = stat.Ino
		}
		answer, errno := gate.hold(ctx, witness)
		if errno != 0 {
			return errno
		}
		if answer != 1 {
			return syscall.EIO
		}
	}
	return 0
}

func (n *proxyNode) child(name string) string {
	return filepath.Join(n.Path(n.RootData.RootNode.EmbeddedInode()), name)
}

func (n *proxyNode) Unlink(ctx context.Context, name string) syscall.Errno {
	path := n.child(name)
	return n.change(ctx, "unlink", path, path, func() syscall.Errno { return n.LoopbackNode.Unlink(ctx, name) })
}

func (n *proxyNode) Rmdir(ctx context.Context, name string) syscall.Errno {
	path := n.child(name)
	return n.change(ctx, "rmdir", path, path, func() syscall.Errno { return n.LoopbackNode.Rmdir(ctx, name) })
}

func (n *proxyNode) Rename(ctx context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	target := filepath.Join(newParent.EmbeddedInode().Path(n.RootData.RootNode.EmbeddedInode()), newName)
	return n.change(ctx, "rename", n.child(name), target, func() syscall.Errno {
		return n.LoopbackNode.Rename(ctx, name, newParent, newName, flags)
	})
}

func (n *proxyNode) Write(ctx context.Context, handle fs.FileHandle, data []byte, offset int64) (uint32, syscall.Errno) {
	path := n.Path(n.RootData.RootNode.EmbeddedInode())
	for _, gate := range n.gates {
		limit, errno := gate.pause(ctx, "write", path, offset, data, handle)
		if errno != 0 {
			return 0, errno
		}
		if limit > 0 {
			data = data[:limit]
		}
	}
	writer, ok := handle.(fs.FileWriter)
	if !ok {
		return 0, syscall.EIO
	}
	return writer.Write(ctx, data, offset)
}

func (n *proxyNode) Fsync(ctx context.Context, handle fs.FileHandle, flags uint32) syscall.Errno {
	path := n.Path(n.RootData.RootNode.EmbeddedInode())
	for _, gate := range n.gates {
		if _, errno := gate.pause(ctx, "fsync", path, 0, nil, handle); errno != 0 {
			return errno
		}
	}
	syncer, ok := handle.(fs.FileFsyncer)
	if !ok {
		return syscall.EIO
	}
	return syncer.Fsync(ctx, flags)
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

// parseGate reads one --gate argument: the fields of a phaseGate and the
// inherited descriptor of the evaluator's socket.
func parseGate(text string) (*phaseGate, error) {
	spec := struct {
		FD        int    `json:"fd"`
		Op        string `json:"op"`
		Path      string `json:"path"`
		Payload   bool   `json:"payload"`
		MinOffset int64  `json:"min_offset"`
		Commit    int    `json:"commit"`
	}{FD: -1, Commit: -1}
	if err := json.Unmarshal([]byte(text), &spec); err != nil {
		return nil, err
	}
	switch spec.Op {
	case "write", "model_tail", "fsync", "renamed", "changed":
	default:
		return nil, fmt.Errorf("unsupported gate operation %q", spec.Op)
	}
	if spec.FD < 0 || spec.Path == "" {
		return nil, fmt.Errorf("a gate needs a descriptor and a path")
	}
	pattern, err := regexp.Compile(spec.Path)
	if err != nil {
		return nil, err
	}
	return &phaseGate{link: os.NewFile(uintptr(spec.FD), "evaluator-phase"), op: spec.Op, path: pattern,
		payload: spec.Payload, minimum: spec.MinOffset, commit: spec.Commit}, nil
}

func newRoot(gates []*phaseGate) (*proxyNode, error) {
	var stat syscall.Stat_t
	if err := syscall.Stat("/backing", &stat); err != nil {
		return nil, err
	}
	data := &fs.LoopbackRoot{Path: "/backing", Dev: uint64(stat.Dev)}
	data.NewNode = func(root *fs.LoopbackRoot, _ *fs.Inode, _ string, _ *syscall.Stat_t) fs.InodeEmbedder {
		return &proxyNode{LoopbackNode: fs.LoopbackNode{RootData: root}, gates: gates}
	}
	root := &proxyNode{LoopbackNode: fs.LoopbackNode{RootData: data}, gates: gates}
	data.RootNode = root
	return root, nil
}

func main() {
	jail := flag.String("jail", "", "evaluator-owned chroot with /backing, /mount and /dev/fuse")
	debug := flag.Bool("debug", false, "trace FUSE operations to the evaluator's stderr")
	var gates []*phaseGate
	flag.Func("gate", "operation to hold back once, as JSON {fd,op,path,payload,min_offset,commit}; repeatable",
		func(text string) error {
			gate, err := parseGate(text)
			if err == nil {
				gates = append(gates, gate)
			}
			return err
		})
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
	root, err := newRoot(gates)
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
