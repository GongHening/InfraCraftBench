package main

import (
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"syscall"
	"testing"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

// Drive the pinned loopback implementation with real directory handles. This
// does not require /dev/fuse, root privileges or an installed mount helper.
func TestRetentionReadAndDirectoryFlush(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"24", "49"} {
		if err := os.Mkdir(filepath.Join(dir, name), 0755); err != nil {
			t.Fatal(err)
		}
	}
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	server := os.NewFile(uintptr(pair[0]), "proxy")
	observer := os.NewFile(uintptr(pair[1]), "driver")
	defer server.Close()
	defer observer.Close()
	gate := &phaseGate{link: server, path: regexp.MustCompile("^$"), op: "readdir", priorCommit: 49}
	data := &fs.LoopbackRoot{Path: dir}
	root := &proxyNode{LoopbackNode: fs.LoopbackNode{RootData: data}, gate: gate}
	data.RootNode = root
	fs.NewNodeFS(root, &fs.Options{})
	ctx := &fuse.Context{Caller: fuse.Caller{Pid: 12345}}
	// Queue a rearm and a normal release just as the Python coordinator does.
	if _, err := observer.Write([]byte{3, 1}); err != nil {
		t.Fatal(err)
	}
	open := func() loopbackDirectory {
		t.Helper()
		handle, flags, errno := root.OpendirHandle(ctx, syscall.O_DIRECTORY)
		d, ok := handle.(loopbackDirectory)
		if !ok || errno != 0 || flags != 0 {
			t.Fatalf("directory handle %T flags %d errno %v", handle, flags, errno)
		}
		return d
	}
	d := open()
	if errno := d.Fsyncdir(ctx, 0); errno != 0 {
		t.Fatal(errno)
	}
	d.Releasedir(ctx, 0)
	if errno := d.Fsyncdir(ctx, 0); errno != syscall.EBADF {
		t.Fatalf("released handle was not closed, fsync returned %v", errno)
	}
	var buf [1]byte
	if _, _, err := unix.Recvfrom(pair[1], buf[:], unix.MSG_PEEK|unix.MSG_DONTWAIT); err != unix.EAGAIN {
		t.Fatalf("open/flush triggered the scan gate: %v", err)
	}

	d = open()
	defer d.Releasedir(ctx, 0)
	decoder := json.NewDecoder(observer)
	for pass := 0; pass < 2; pass++ {
		if pass == 1 {
			if errno := d.Seekdir(ctx, 0); errno != 0 {
				t.Fatal(errno)
			}
		}
		seen := map[string]bool{}
		for {
			entry, errno := d.Readdirent(ctx)
			if errno != 0 {
				t.Fatal(errno)
			}
			if entry == nil {
				break
			}
			seen[entry.Name] = true
			if entry.Name == "49" {
				var event struct {
					Entry string
					Pid   uint32
					Inode uint64 `json:"commit_inode"`
				}
				if err := decoder.Decode(&event); err != nil {
					t.Fatal(err)
				}
				if event.Entry != entry.Name || event.Pid != 12345 || event.Inode != entry.Ino {
					t.Fatalf("incorrect scan witness %+v", event)
				}
			}
		}
		if !seen["24"] || !seen["49"] || gate.used.Load() != (pass == 1) {
			t.Fatalf("pass %d lost entries or did not honor release command: %v", pass, seen)
		}
	}
}

func TestModelRequestIdentity(t *testing.T) {
	header := []byte(`{"tokens.weight":{"dtype":"F32","shape":[3],"data_offsets":[0,12]}}`)
	first := make([]byte, 8)
	binary.LittleEndian.PutUint64(first, uint64(len(header)))
	first = append(first, header...)
	first = append(first, 1, 2, 3, 4)
	for _, path := range []string{"ckpt/job-x/.staging-74-a/.tmpxbYDUK", "ckpt/x/.staging-74-a/model.safetensors"} {
		start := &phaseGate{op: "model_start"}
		if start.modelRequest(path, 26, 0, first[:10]) || !start.modelRequest(path, 26, 0, first) {
			t.Fatal("only complete first headers can be candidates")
		}
		tail := &phaseGate{op: "model_tail"}
		offset := int64(len(first))
		if tail.modelRequest(path, 26, 0, first) || tail.modelRequest(path, 26, offset, make([]byte, 4)) ||
			tail.modelRequest(path, 27, offset, make([]byte, 8)) ||
			tail.modelRequest(path+"other", 26, offset, make([]byte, 8)) ||
			!tail.modelRequest(path, 26, offset, make([]byte, 8)) {
			t.Fatal("tail must be the same inode and path, ending at the declared model size")
		}
	}
}

func TestGateBindsFileHandle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "payload")
	fd, err := syscall.Open(path, syscall.O_CREAT|syscall.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	server := os.NewFile(uintptr(pair[0]), "proxy")
	observer := os.NewFile(uintptr(pair[1]), "driver")
	defer server.Close()
	defer observer.Close()
	gate := &phaseGate{link: server, path: regexp.MustCompile("manifest"), op: "fsync", priorCommit: -1}
	if _, err := observer.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	ctx := &fuse.Context{Caller: fuse.Caller{Pid: 42}}
	if _, errno := gate.pause(ctx, "fsync", "manifest.json", 0, nil, nil, fs.NewLoopbackFile(fd)); errno != 0 {
		t.Fatal(errno)
	}
	var witness struct{ Inode uint64 }
	if err := json.NewDecoder(observer).Decode(&witness); err != nil {
		t.Fatal(err)
	}
	var st syscall.Stat_t
	if err := syscall.Stat(path, &st); err != nil || witness.Inode != st.Ino {
		t.Fatalf("inode %d, want %d, err=%v", witness.Inode, st.Ino, err)
	}
}
