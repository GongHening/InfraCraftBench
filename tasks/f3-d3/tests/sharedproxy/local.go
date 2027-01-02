// The power-loss deployment has a separate local volume on every node.
// Each tmpfs inode keeps its last flushed file contents outside the mount.
// Names may survive a crash, including an unflushed rename. An inode keeps
// its durable bytes when moved or linked under another name.
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

// A kernel passthrough handle could bypass both the local flush observer
// and the shared volume's write gates.
type observedFile struct{ *fs.LoopbackFile }

func (*observedFile) PassthroughFd() (int, bool) { return 0, false }

type localVolume struct {
	mu      sync.Mutex
	flushed string
}

type localNode struct {
	fs.LoopbackNode
	volume *localVolume
}

type localFile struct {
	observedFile
	volume      *localVolume
	synchronous bool
}

func localRoot(data *fs.LoopbackRoot, flushed string) *localNode {
	volume := &localVolume{flushed: flushed}
	data.NewNode = func(root *fs.LoopbackRoot, _ *fs.Inode, _ string, _ *syscall.Stat_t) fs.InodeEmbedder {
		return &localNode{fs.LoopbackNode{RootData: root}, volume}
	}
	root := &localNode{fs.LoopbackNode{RootData: data}, volume}
	data.RootNode = root
	return root
}

// The kernel checks the caller's requested permissions. The proxy needs
// to read back a flushed file even for a write-only application handle.
func observedFlags(flags uint32) uint32 {
	if flags&syscall.O_ACCMODE == syscall.O_WRONLY {
		return flags&^syscall.O_ACCMODE | syscall.O_RDWR
	}
	return flags
}

func (n *localNode) wrap(handle fs.FileHandle, flags uint32) fs.FileHandle {
	if handle == nil {
		return nil
	}
	return &localFile{observedFile{handle.(*fs.LoopbackFile)}, n.volume, flags&(unix.O_SYNC|unix.O_DSYNC) != 0}
}

func (n *localNode) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	file, options, errno := n.LoopbackNode.Open(ctx, observedFlags(flags))
	return n.wrap(file, flags), options, errno
}

func (n *localNode) Create(ctx context.Context, name string, flags, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	inode, file, options, errno := n.LoopbackNode.Create(ctx, name, observedFlags(flags), mode, out)
	return inode, n.wrap(file, flags), options, errno
}

func (f *localFile) Write(ctx context.Context, data []byte, offset int64) (uint32, syscall.Errno) {
	f.volume.mu.Lock()
	defer f.volume.mu.Unlock()
	written, errno := f.LoopbackFile.Write(ctx, data, offset)
	if errno == 0 && f.synchronous {
		f.capture()
	}
	return written, errno
}

func (f *localFile) Fsync(ctx context.Context, flags uint32) syscall.Errno {
	f.volume.mu.Lock()
	defer f.volume.mu.Unlock()
	errno := f.LoopbackFile.Fsync(ctx, flags)
	if errno == 0 {
		f.capture()
	}
	return errno
}

func (f *localFile) capture() {
	if err := f.snapshot(); err != nil {
		// An observer failure invalidates the cut. It cannot change the
		// result of the caller's successful flush.
		log.Printf("local snapshot failed: %v", err)
	}
}

func (f *localFile) snapshot() error {
	fd, ok := f.LoopbackFile.PassthroughFd()
	if !ok {
		return syscall.EBADF
	}
	var stat syscall.Stat_t
	if err := syscall.Fstat(fd, &stat); err != nil {
		return err
	}
	if stat.Nlink == 0 || stat.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return nil
	}
	dup, err := syscall.Dup(fd)
	if err != nil {
		return err
	}
	source := os.NewFile(uintptr(dup), "flushed file")
	defer source.Close()
	name := filepath.Join(f.volume.flushed, strconv.FormatUint(stat.Ino, 10))
	temp, err := os.CreateTemp(f.volume.flushed, ".copy-")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	count, err := io.Copy(temp, io.NewSectionReader(source, 0, stat.Size))
	if closeErr := temp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if count != stat.Size {
		return fmt.Errorf("flushed %d bytes, copied %d", stat.Size, count)
	}
	return os.Rename(temp.Name(), name)
}

// SQLite creates and removes a rollback journal on every transaction.
// Reclaim the copy when the last name of an inode disappears.
func (n *localNode) replacing(path string, change func() syscall.Errno) syscall.Errno {
	n.volume.mu.Lock()
	defer n.volume.mu.Unlock()
	var old syscall.Stat_t
	last := syscall.Lstat(filepath.Join(n.RootData.Path, path), &old) == nil && old.Nlink == 1 && old.Mode&syscall.S_IFMT == syscall.S_IFREG
	errno := change()
	if errno == 0 && last {
		if err := os.Remove(filepath.Join(n.volume.flushed, strconv.FormatUint(old.Ino, 10))); err != nil && !os.IsNotExist(err) {
			log.Printf("local snapshot failed: %v", err)
		}
	}
	return errno
}

func (n *localNode) Unlink(ctx context.Context, name string) syscall.Errno {
	target := filepath.Join(n.Path(n.RootData.RootNode.EmbeddedInode()), name)
	return n.replacing(target, func() syscall.Errno { return n.LoopbackNode.Unlink(ctx, name) })
}

func (n *localNode) Rename(ctx context.Context, name string, parent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	target := filepath.Join(parent.EmbeddedInode().Path(n.RootData.RootNode.EmbeddedInode()), newName)
	change := func() syscall.Errno { return n.LoopbackNode.Rename(ctx, name, parent, newName, flags) }
	if flags != 0 || target == filepath.Join(n.Path(n.RootData.RootNode.EmbeddedInode()), name) {
		return change()
	}
	return n.replacing(target, change)
}
