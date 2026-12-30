package main

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"syscall"
	"testing"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

func gateLink(t *testing.T) (*os.File, *os.File) {
	t.Helper()
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	server := os.NewFile(uintptr(pair[0]), "proxy")
	observer := os.NewFile(uintptr(pair[1]), "driver")
	t.Cleanup(func() { server.Close(); observer.Close() })
	return server, observer
}

func TestNamespaceGateSelection(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "ckpt/job/49"), 0755); err != nil {
		t.Fatal(err)
	}
	renamed := &phaseGate{op: "renamed", path: regexp.MustCompile("^ckpt/[^/]+/60$"), commit: -1}
	changed := &phaseGate{op: "changed", path: regexp.MustCompile("^ckpt/[^/]+/.+"), commit: 60}
	const stage, final = "ckpt/job/.staging-60-a", "ckpt/job/60"
	if !renamed.awaits(dir, "rename", stage, final) || renamed.awaits(dir, "rename", final, stage) ||
		renamed.awaits(dir, "rmdir", final, final) {
		t.Fatal("renamed is a rename to the matching path")
	}
	if changed.awaits(dir, "rename", stage, final) || changed.awaits(dir, "unlink", "ckpt/job/49/extra.json", "ckpt/job/49/extra.json") {
		t.Fatal("a change before the commit was selected")
	}
	if err := os.Mkdir(filepath.Join(dir, final), 0755); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"ckpt/job/49/extra.json", "ckpt/job/49", "ckpt/job/final.safetensors.tmp"} {
		if !changed.awaits(dir, "unlink", path, path) || !changed.awaits(dir, "rename", path, "trash/x") {
			t.Fatalf("the change of %s after the commit was not selected", path)
		}
	}
	if changed.awaits(dir, "unlink", "ckpt/other/49/extra.json", "ckpt/other/49/extra.json") ||
		changed.awaits(dir, "rmdir", "ckpt/job", "ckpt/job") {
		t.Fatal("a change outside the job directory of the commit was selected")
	}
	changed.used.Store(true)
	if changed.awaits(dir, "rmdir", "ckpt/job/49", "ckpt/job/49") {
		t.Fatal("a gate holds one operation")
	}
}

// Drive the pinned loopback implementation directly. This does not require
// /dev/fuse, root privileges or an installed mount helper.
func TestRenameIsHeldAfterItTookEffect(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"stage", "next"} {
		if err := os.Mkdir(filepath.Join(dir, name), 0755); err != nil {
			t.Fatal(err)
		}
	}
	server, observer := gateLink(t)
	gate := &phaseGate{link: server, op: "renamed", path: regexp.MustCompile("^[0-9]+$"), commit: -1}
	data := &fs.LoopbackRoot{Path: dir}
	root := &proxyNode{LoopbackNode: fs.LoopbackNode{RootData: data}, gates: []*phaseGate{gate}}
	data.RootNode = root
	fs.NewNodeFS(root, &fs.Options{})
	ctx := &fuse.Context{Caller: fuse.Caller{Pid: 12345}}
	done := make(chan syscall.Errno, 1)
	go func() { done <- root.Rename(ctx, "stage", root, "60", 0) }()
	var witness struct {
		Op, Source, Path string
		Pid              uint32
		Inode            uint64
	}
	if err := json.NewDecoder(observer).Decode(&witness); err != nil {
		t.Fatal(err)
	}
	var stat syscall.Stat_t
	if err := syscall.Stat(filepath.Join(dir, "60"), &stat); err != nil {
		t.Fatalf("the rename was held before it took effect: %v", err)
	}
	if witness.Op != "rename" || witness.Source != "stage" || witness.Path != "60" || witness.Pid != 12345 || witness.Inode != stat.Ino {
		t.Fatalf("incorrect witness %+v", witness)
	}
	select {
	case errno := <-done:
		t.Fatalf("the reply was not held: %v", errno)
	default:
	}
	if _, err := observer.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	if errno := <-done; errno != 0 {
		t.Fatal(errno)
	}
	if errno := root.Rename(ctx, "next", root, "70", 0); errno != 0 {
		t.Fatalf("a second rename was held: %v", errno)
	}
	if errno := root.Rmdir(ctx, "70"); errno != 0 {
		t.Fatal(errno)
	}
}

func TestGateArguments(t *testing.T) {
	fd, err := syscall.Dup(2)
	if err != nil {
		t.Fatal(err)
	}
	gate, err := parseGate(fmt.Sprintf(`{"fd":%d,"op":"write","path":"x$","payload":true,"min_offset":1}`, fd))
	if err != nil {
		t.Fatal(err)
	}
	defer gate.link.Close()
	if gate.op != "write" || !gate.payload || gate.minimum != 1 || gate.commit != -1 {
		t.Fatalf("gate for %s with payload %v, offset %d, commit %d", gate.op, gate.payload, gate.minimum, gate.commit)
	}
	for _, text := range []string{`{"op":"write","path":"x"}`, `{"fd":2,"op":"readdir","path":"x"}`, `{"fd":2,"op":"fsync"}`, `{`} {
		if _, err := parseGate(text); err == nil {
			t.Fatalf("accepted %s", text)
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
		tail := &phaseGate{op: "model_tail"}
		offset := int64(len(first))
		if tail.modelRequest(path, 26, 0, first[:10]) || tail.modelRequest(path, 26, offset, make([]byte, 8)) {
			t.Fatal("only complete first headers can be candidates")
		}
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
	server, observer := gateLink(t)
	gate := &phaseGate{link: server, path: regexp.MustCompile("manifest"), op: "fsync", commit: -1}
	if _, err := observer.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	ctx := &fuse.Context{Caller: fuse.Caller{Pid: 42}}
	if _, errno := gate.pause(ctx, "fsync", "manifest.json", 0, nil, fs.NewLoopbackFile(fd)); errno != 0 {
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
