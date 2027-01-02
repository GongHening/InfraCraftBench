package main

import (
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

func TestLocalFlushes(t *testing.T) {
	dir, flushed := t.TempDir(), t.TempDir()
	root := localRoot(&fs.LoopbackRoot{Path: dir}, flushed)
	fs.NewNodeFS(root, &fs.Options{})
	ctx := &fuse.Context{Caller: fuse.Caller{Pid: 12345}}
	for _, flags := range []uint32{syscall.O_WRONLY, syscall.O_RDWR, syscall.O_WRONLY | unix.O_DSYNC} {
		name := "journal"
		var out fuse.EntryOut
		_, handle, _, errno := root.Create(ctx, name, flags, 0600, &out)
		if errno != 0 {
			t.Fatal(errno)
		}
		file := handle.(*localFile)
		if _, ok := file.PassthroughFd(); ok {
			t.Fatal("observer bypassed")
		}
		if _, errno := file.Write(ctx, []byte("kept"), 0); errno != 0 {
			t.Fatal(errno)
		}
		stable := filepath.Join(flushed, strconv.FormatUint(out.Ino, 10))
		if flags&unix.O_DSYNC == 0 {
			if _, err := os.Stat(stable); !os.IsNotExist(err) {
				t.Fatal("copied before flush")
			}
			if errno := file.Fsync(ctx, 1); errno != 0 {
				t.Fatal(errno)
			}
		}
		if got, err := os.ReadFile(stable); err != nil || string(got) != "kept" {
			t.Fatalf("snapshot %q: %v", got, err)
		}
		if errno := root.Rename(ctx, name, root, "db", 0); errno != 0 {
			t.Fatal(errno)
		}
		if _, errno := file.Write(ctx, []byte("more"), 4); errno != 0 {
			t.Fatal(errno)
		}
		if errno := file.Flush(ctx); errno != 0 {
			t.Fatal(errno)
		}
		want := "kept"
		if flags&unix.O_DSYNC != 0 {
			want += "more"
		}
		if got, err := os.ReadFile(stable); err != nil || string(got) != want {
			t.Fatalf("snapshot %q: %v", got, err)
		}
		if errno := file.Fsync(ctx, 0); errno != 0 {
			t.Fatal(errno)
		}
		if errno := file.Release(ctx); errno != 0 {
			t.Fatal(errno)
		}
		if got, err := os.ReadFile(stable); err != nil || string(got) != "keptmore" {
			t.Fatalf("snapshot %q: %v", got, err)
		}
		if errno := root.Unlink(ctx, "db"); errno != 0 {
			t.Fatal(errno)
		}
		if _, err := os.Stat(stable); !os.IsNotExist(err) {
			t.Fatal("deleted file retained")
		}
	}
}
