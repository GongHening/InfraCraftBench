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
			t.Fatal("a gap in a file header cannot establish the tensor layout")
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
	if errno := gate.pause(ctx, "fsync", "manifest.json", 0, nil, fs.NewLoopbackFile(fd)); errno != 0 {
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

func TestSplitModelHeader(t *testing.T) {
	header := []byte(`{"tokens.weight":{"dtype":"F32","shape":[3],"data_offsets":[0,12]}}`)
	body := make([]byte, 8)
	binary.LittleEndian.PutUint64(body, uint64(len(header)))
	body = append(append(body, header...), make([]byte, 12)...)
	for _, width := range []int{1, 3, 8, 9, 30, 72, len(body)} {
		gate := &phaseGate{op: "model_tail"}
		for offset := 0; offset < len(body); offset += width {
			end := min(len(body), offset+width)
			got := gate.modelRequest(".tmpA", 26, int64(offset), body[offset:end])
			if got != (end == len(body)) {
				t.Fatalf("width %d, offset %d: selected=%t", width, offset, got)
			}
		}
	}
}

func TestManifestFlushAfterPartialSyncs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "manifest.json")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	server, observer := gateLink(t)
	gate := &phaseGate{link: server, op: "manifest_flush", path: regexp.MustCompile("manifest.json$")}
	ctx := &fuse.Context{Caller: fuse.Caller{Pid: 42}}
	handle := fs.NewLoopbackFile(int(file.Fd()))
	if _, err := observer.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	var offset int64
	chunks := []string{"", "{\"files\":[", "{\"path\":\"x\"}", "]}", "\n"}
	for index, chunk := range chunks {
		if chunk != "" {
			if errno := gate.pause(ctx, "write", path, offset, []byte(chunk), handle); errno != 0 {
				t.Fatal(errno)
			}
			if _, err := file.WriteString(chunk); err != nil {
				t.Fatal(err)
			}
			offset += int64(len(chunk))
		}
		if index == 3 {
			continue
		}
		if errno := gate.pause(ctx, "fsync", path, 0, nil, handle); errno != 0 {
			t.Fatal(errno)
		}
		if gate.used.Load() != (index == len(chunks)-1) {
			t.Fatalf("wrong flush selected after chunk %d", index)
		}
	}
}

func TestExtraWriteBoundaries(t *testing.T) {
	body := []byte(`{"completed_step":49,"t":"}","other":[{"s":"\\\"}"}]}`)
	if !json.Valid(body) {
		t.Fatal("bad test body")
	}
	for _, width := range []int{1, 3, 8, 19, 128} {
		path := filepath.Join(t.TempDir(), "extra.json")
		file, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		server, observer := gateLink(t)
		gate := &phaseGate{link: server, op: "json_tail", path: regexp.MustCompile("extra.json$"), payload: true}
		ctx := &fuse.Context{Caller: fuse.Caller{Pid: 42}}
		if _, err := observer.Write([]byte{2, 1}); err != nil {
			t.Fatal(err)
		}
		for offset := 0; offset < len(body); offset += width {
			end := min(len(body), offset+width)
			chunk := body[offset:end]
			errno := gate.pause(ctx, "write", path, int64(offset), chunk, fs.NewLoopbackFile(int(file.Fd())))
			if end < len(body) {
				if errno != 0 || gate.used.Load() {
					t.Fatal("incomplete JSON selected")
				}
				if _, err := file.Write(chunk); err != nil {
					t.Fatal(err)
				}
				continue
			}
			if errno != syscall.ENOSPC {
				t.Fatalf("width %d got %v, expected ENOSPC", width, errno)
			}
			var witness struct {
				Offset  int
				Payload []byte
			}
			if err := json.NewDecoder(observer).Decode(&witness); err != nil {
				t.Fatal(err)
			}
			prefix, err := os.ReadFile(path)
			if err != nil || witness.Offset != len(prefix) || string(append(prefix, witness.Payload...)) != string(body) {
				t.Fatalf("width %d: wrong snapshot", width)
			}
		}
	}
}
