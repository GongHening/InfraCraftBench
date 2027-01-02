package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
)

// control serves the volume's control endpoints without a mount.
func control(t *testing.T) *httptest.Server {
	t.Helper()
	g = newVolume("/backing", 0)
	gate = gateState{}
	server := httptest.NewServer(g.controlHandler("test"))
	t.Cleanup(server.Close)
	return server
}

func call(t *testing.T, server *httptest.Server, method, path string, body any) map[string]any {
	t.Helper()
	var payload bytes.Buffer
	if body != nil {
		json.NewEncoder(&payload).Encode(body)
	}
	request, _ := http.NewRequest(method, server.URL+path, &payload)
	request.Header.Set("Authorization", "Bearer test")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		t.Fatalf("%s %s: HTTP %d", method, path, response.StatusCode)
	}
	var out map[string]any
	json.NewDecoder(response.Body).Decode(&out)
	return out
}

func waitForHit(t *testing.T, server *httptest.Server) map[string]any {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		s := call(t, server, "GET", "/stats", nil)
		if s["armed_hit"] == true {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("checkpoint not reached: %v", s)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestCrashCheckpointEvidence(t *testing.T) {
	server := control(t)
	g.backing = t.TempDir()
	path := filepath.Join(g.backing, "log")
	h := opened(t, path, nil)
	defer closed(h)
	status := func() map[string]any { return call(t, server, "GET", "/stats", nil) }
	call(t, server, "POST", "/arm", map[string]any{
		"op": "fsync", "path_substr": "/log", "when": "after", "nth": 2})
	g.checkpoint("fsync", path, "before")
	g.checkpoint("fsync", filepath.Join(g.backing, "other"), "after")
	if s := status(); s["armed_seen"] != float64(0) {
		t.Fatalf("counted an unrelated operation: %v", s)
	}
	g.checkpoint("fsync", path, "after")
	if s := status(); s["armed_seen"] != float64(1) || s["armed_hit"] != false || s["armed_at_ns"] != float64(0) {
		t.Fatalf("one matching operation: %v", s)
	}
	start := monoNS()
	done := make(chan syscall.Errno, 1)
	go func() { done <- h.Fsync(context.Background(), 0) }()
	s := waitForHit(t, server)
	at, _ := s["armed_at_ns"].(float64)
	if s["armed_hit"] != true || s["armed_seen"] != float64(2) || s["armed_path"] != path ||
		at < float64(start) || at > float64(monoNS()) {
		t.Fatalf("checkpoint evidence: %v", s)
	}
	// The crash needs the same flush lock as truncation. The held fsync must
	// have released it before stopping at the checkpoint.
	crash := call(t, server, "POST", "/crash", map[string]any{"mode": "drop"})
	if <-done != syscall.EIO || crash["armed_seen"] != s["armed_seen"] || crash["armed_at_ns"] != at {
		t.Fatalf("crash evidence %v differs from %v", crash, s)
	}
	if s := status(); s["armed_seen"] != float64(0) || s["armed_at_ns"] != float64(0) || s["armed_hit"] != false {
		t.Fatalf("stale evidence after crash: %v", s)
	}
}

func TestCrashDuringDataOperation(t *testing.T) {
	for _, op := range []string{"read", "write"} {
		for _, when := range []string{"before", "after"} {
			t.Run(op+"/"+when, func(t *testing.T) {
				server := control(t)
				g.backing, g.quota = t.TempDir(), 1024
				path := filepath.Join(g.backing, "log")
				if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
					t.Fatal(err)
				}
				h := opened(t, path, nil)
				defer closed(h)
				call(t, server, "POST", "/arm", map[string]any{"op": op, "when": when})
				done := make(chan syscall.Errno, 1)
				go func() {
					if op == "read" {
						_, errno := h.Read(context.Background(), make([]byte, 3), 0)
						done <- errno
					} else {
						_, errno := h.Write(context.Background(), []byte("NEW"), 0)
						done <- errno
					}
				}()
				status := waitForHit(t, server)
				want := float64(0)
				if op == "write" && when == "after" {
					want = 3
				}
				cut := call(t, server, "POST", "/crash", map[string]any{"mode": "drop"})
				if errno := <-done; errno != syscall.EIO || status["armed_path"] != path ||
					status["dirty_bytes"] != want || cut["dropped_bytes"] != want {
					t.Fatalf("held operation: %v, status %v, crash %v", errno, status, cut)
				}
			})
		}
	}
}

// held runs one traced operation in the background and reports when it returned and with what.
func held(op, path, when string) chan bool {
	done := make(chan bool, 1)
	go func() { done <- pass(context.Background(), op, "/backing"+path, when) }()
	return done
}

func returned(done chan bool) (bool, bool) {
	select {
	case abandoned := <-done:
		return true, abandoned
	case <-time.After(150 * time.Millisecond):
		return false, false
	}
}

func TestGateHoldsTheNthMatchingOperationUntilReleased(t *testing.T) {
	server := control(t)
	call(t, server, "POST", "/block", map[string]any{"ops": []string{"write"}, "path_substr": "/ckpt/j/", "when": "after", "nth": 2})
	for _, probe := range []struct{ op, path, when string }{
		{"write", "/ckpt/j/.s/model", "after"},  // first match: counted, not held
		{"write", "/ckpt/j/.s/model", "before"}, // wrong side of the operation
		{"fsync", "/ckpt/j/.s/model", "after"},  // another operation
		{"write", "/state/jobs.db", "after"},    // another path
	} {
		if finished, _ := returned(held(probe.op, probe.path, probe.when)); !finished {
			t.Fatalf("%v must not be held", probe)
		}
	}
	second := held("write", "/ckpt/j/.s/model", "after")
	if finished, _ := returned(second); finished {
		t.Fatal("the second matching write must be held")
	}
	status := call(t, server, "GET", "/block", nil)
	if status["hit"] != true || status["op"] != "write" || status["path"] != "/ckpt/j/.s/model" {
		t.Fatalf("status %v", status)
	}
	if finished, _ := returned(held("write", "/ckpt/j/.s/optim", "after")); !finished {
		t.Fatal("a gate holds one operation only")
	}
	call(t, server, "POST", "/unblock", map[string]any{})
	if finished, abandoned := returned(second); !finished || abandoned {
		t.Fatalf("released operation: finished=%v abandoned=%v", finished, abandoned)
	}
}

func TestGateWaitsForItsPrecondition(t *testing.T) {
	server := control(t)
	call(t, server, "POST", "/block", map[string]any{
		"ops": []string{"unlink", "rmdir"}, "path_substr": "/ckpt/j/", "when": "after",
		"prior": map[string]any{"ops": []string{"fsyncdir"}, "path_substr": "/ckpt/j", "exact": true}})
	if finished, _ := returned(held("unlink", "/ckpt/j/.s/tmp", "after")); !finished {
		t.Fatal("before the precondition nothing is held")
	}
	if finished, _ := returned(held("fsyncdir", "/ckpt/j/.s", "after")); !finished {
		t.Fatal("a flush of another directory is not the precondition")
	}
	if call(t, server, "GET", "/block", nil)["prior_seen"] != false {
		t.Fatal("exact precondition matched a longer path")
	}
	if finished, _ := returned(held("fsyncdir", "/ckpt/j", "after")); !finished {
		t.Fatal("the precondition itself is not held")
	}
	removal := held("unlink", "/ckpt/j/24/model", "after")
	if finished, _ := returned(removal); finished {
		t.Fatal("the first removal after the precondition must be held")
	}
	call(t, server, "POST", "/unblock", map[string]any{"abandon": true})
	if finished, abandoned := returned(removal); !finished || !abandoned {
		t.Fatalf("abandoned release: finished=%v abandoned=%v", finished, abandoned)
	}
}

func TestGateExclusionAndRearming(t *testing.T) {
	server := control(t)
	body := map[string]any{"ops": []string{"fsync"}, "path_substr": "/ckpt/j/", "path_not_substr": "manifest", "when": "before"}
	call(t, server, "POST", "/block", body)
	if finished, _ := returned(held("fsync", "/ckpt/j/.s/manifest.json", "before")); !finished {
		t.Fatal("an excluded path must pass")
	}
	shard := held("fsync", "/ckpt/j/.s/model", "before")
	if finished, _ := returned(shard); finished {
		t.Fatal("the shard flush must be held")
	}
	call(t, server, "POST", "/block", body) // arming again never leaves an operation behind
	if finished, _ := returned(shard); !finished {
		t.Fatal("re-arming must release the held operation")
	}
	if call(t, server, "GET", "/block", nil)["hit"] != false {
		t.Fatal("a new gate starts unhit")
	}
}

func TestDelayAppliesToChosenOperationsForALimitedTime(t *testing.T) {
	server := control(t)
	h := opened(t, filepath.Join(t.TempDir(), "a"), nil)
	defer closed(h)
	call(t, server, "POST", "/delay", map[string]any{"ops": []string{"fsync", "read"}, "ms": 120, "duration_ms": 10000})
	started := time.Now()
	pass(context.Background(), "write", "/backing/a", "before")
	if time.Since(started) > 60*time.Millisecond {
		t.Fatal("an operation that was not chosen was delayed")
	}
	started = time.Now()
	pass(context.Background(), "fsync", "/backing/a", "before")
	if time.Since(started) < 100*time.Millisecond {
		t.Fatal("the chosen operation was not delayed")
	}
	started = time.Now()
	if _, errno := h.Read(context.Background(), make([]byte, 1), 0); errno != 0 || time.Since(started) < 100*time.Millisecond {
		t.Fatalf("expected a delayed read, got %v after %s", errno, time.Since(started))
	}
	call(t, server, "POST", "/delay", map[string]any{"ops": []string{}, "ms": 0, "duration_ms": 0})
	started = time.Now()
	pass(context.Background(), "fsync", "/backing/a", "before")
	if time.Since(started) > 60*time.Millisecond {
		t.Fatal("the delay outlived its removal")
	}
}

func TestBoundedSpaceErrorAndFill(t *testing.T) {
	server := control(t)
	g.backing, g.quota = t.TempDir(), 1024
	h := opened(t, filepath.Join(g.backing, "log"), nil)
	defer closed(h)
	ctx := context.Background()
	write := func(off int64, want syscall.Errno) {
		t.Helper()
		if _, errno := h.Write(ctx, []byte("x"), off); errno != want {
			t.Fatalf("write at %d: got %v, want %v", off, errno, want)
		}
	}
	set := func(attempts, ms int) {
		t.Helper()
		out := call(t, server, "POST", "/space-error", map[string]int{"attempts": attempts, "duration_ms": ms})
		if out["attempts"] != float64(attempts) || out["duration_ms"] != float64(ms) {
			t.Fatalf("space error not confirmed: %v", out)
		}
	}
	write(0, 0)
	set(2, 60000)
	write(0, 0) // no growth
	write(1, syscall.ENOSPC)
	if errno := h.Allocate(ctx, 0, 16, 0); errno != syscall.ENOSPC {
		t.Fatalf("allocation returned %v", errno)
	}
	write(1, 0) // both attempts consumed
	if s := call(t, server, "GET", "/stats", nil); s["enospc"] != float64(2) || s["filler_bytes"] != float64(0) {
		t.Fatalf("bounded error accounting: %v", s)
	}
	set(1024, 60000)
	set(0, 0)
	write(2, 0)
	call(t, server, "POST", "/fill", map[string]int{"bytes": -1})
	write(3, syscall.ENOSPC)
	call(t, server, "POST", "/fill", map[string]int{"bytes": 0})
	write(3, 0)
}

func startOperationLog(t *testing.T) {
	t.Helper()
	control(t)
	path := filepath.Join(t.TempDir(), "oplog.jsonl")
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	ops = &opLog{file: file}
	t.Cleanup(func() { ops = nil; file.Close() })
}

func operationRows(t *testing.T) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(ops.file.Name())
	if err != nil {
		t.Fatal(err)
	}
	var rows []map[string]any
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		var row map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
	}
	return rows
}

func TestWriteHashesRequireOptInAndSuccess(t *testing.T) {
	startOperationLog(t)
	g.backing, g.quota = t.TempDir(), 8
	h := opened(t, filepath.Join(g.backing, "file"), nil)
	defer closed(h)
	ctx := context.Background()
	h.Write(ctx, []byte("skip"), 0)
	ops.writeHashes = true
	h.Write(ctx, []byte("data"), 3)
	h.Write(ctx, []byte("full"), 7)
	rows := operationRows(t)
	digest := sha256.Sum256([]byte("data"))
	if len(rows) != 3 || rows[0]["sha256"] != nil || rows[1]["sha256"] != hex.EncodeToString(digest[:]) ||
		rows[1]["off"] != float64(3) || rows[1]["len"] != float64(4) ||
		rows[2]["errno"] != float64(syscall.ENOSPC) || rows[2]["sha256"] != nil {
		t.Fatalf("unexpected write records: %v", rows)
	}
}

func TestOperationLogRecordsVolumePathsInOrder(t *testing.T) {
	startOperationLog(t)
	record(context.Background(), "rename", "/backing/ckpt/j/.s", 0, "to", "/ckpt/j/24", "ino", uint64(7))
	record(context.Background(), "write", "/backing/ckpt/j/25/model", 28)
	record(context.Background(), "fsyncdir", "/backing", 0)
	rows := operationRows(t)
	if len(rows) != 3 {
		t.Fatalf("%d records", len(rows))
	}
	if rows[0]["op"] != "rename" || rows[0]["path"] != "/ckpt/j/.s" || rows[0]["to"] != "/ckpt/j/24" || rows[0]["errno"] != float64(0) {
		t.Fatalf("first record %v", rows[0])
	}
	if rows[1]["errno"] != float64(28) || rows[2]["path"] != "/" {
		t.Fatalf("records %v %v", rows[1], rows[2])
	}
	for index, row := range rows {
		if row["seq"] != float64(index) || row["t_ns"].(float64) <= 0 {
			t.Fatalf("record %d has seq %v t_ns %v", index, row["seq"], row["t_ns"])
		}
	}
}

func TestRemovedFileLeavesNoCacheToTheNextFileWithItsInodeNumber(t *testing.T) {
	control(t)
	t.Cleanup(func() { reclaimUnlinked = false })
	extra := func() int64 {
		g.mu.Lock()
		defer g.mu.Unlock()
		return g.extraLocked()
	}
	dirty := func(ino uint64) *fileState {
		st := g.state(ino, "/backing/old", nil)
		st.recs, st.dirty, st.size = []rec{{off: 0, data: []byte("unsynced")}}, 8, 8
		return st
	}

	reclaimUnlinked = false
	held := dirty(7)
	g.detach(7)
	if g.cached(7) != nil {
		t.Fatal("the cache of a removed file stayed under its inode number")
	}
	if next := g.state(7, "/backing/new", nil); next == held || len(next.recs) != 0 || next.size != 0 {
		t.Fatalf("the next file with the number starts with %d records", len(next.recs))
	}
	if len(held.recs) != 1 {
		t.Fatal("an open descriptor lost what it holds")
	}
	if extra() != 8 {
		t.Fatalf("without --reclaim-unlinked the unsynced bytes stay on the books, got %d", extra())
	}
	if out := g.crash("drop", 1); out["dropped_bytes"] != int64(8) || extra() != 0 || len(held.recs) != 0 {
		t.Fatalf("a crash must drop them: %v, %d on the books", out, extra())
	}

	reclaimUnlinked = true
	dirty(9)
	g.detach(9)
	if g.cached(9) != nil || extra() != 0 {
		t.Fatalf("--reclaim-unlinked frees the bytes at once, %d on the books", extra())
	}
}

func TestCachePathsFollowRenamesOfFilesAndDirectories(t *testing.T) {
	control(t)
	file := g.state(1, "/backing/ckpt/j/.staging/model", nil)
	other := g.state(2, "/backing/ckpt/j/.staging-old/model", nil)
	plain := g.state(3, "/backing/state/a.tmp", nil)
	g.moved("/backing/ckpt/j/.staging", "/backing/ckpt/j/24", false)
	g.moved("/backing/state/a.tmp", "/backing/state/a", false)
	if file.path != "/backing/ckpt/j/24/model" || plain.path != "/backing/state/a" {
		t.Fatalf("paths %q %q", file.path, plain.path)
	}
	if other.path != "/backing/ckpt/j/.staging-old/model" {
		t.Fatalf("a directory whose name only starts the same was renamed too: %q", other.path)
	}
	g.moved("/backing/ckpt/j/24", "/backing/ckpt/j/.staging-old", true)
	if file.path != "/backing/ckpt/j/.staging-old/model" || other.path != "/backing/ckpt/j/24/model" {
		t.Fatalf("exchange: %q %q", file.path, other.path)
	}
}

func TestCrashNeverWritesIntoTheFileThatTookOverAPath(t *testing.T) {
	control(t)
	dir := t.TempDir()
	g.backing = dir
	path := filepath.Join(dir, "a")
	if err := os.WriteFile(path, []byte("durable"), 0o600); err != nil {
		t.Fatal(err)
	}
	info, _ := os.Stat(path)
	ino := info.Sys().(*syscall.Stat_t).Ino
	// The cache of a file that no longer has this path: its records must not reach the file that has it now.
	stale := g.state(ino+1, path, nil)
	stale.recs, stale.dirty, stale.size = []rec{{off: 0, data: []byte("STALE!!")}}, 7, 7
	own := g.state(ino, path, nil)
	own.recs, own.dirty, own.size, own.backingSize = []rec{{off: 7, data: []byte("+torn")}}, 5, 12, 7
	out := g.crash("torn", 3)
	if data, _ := os.ReadFile(path); !bytes.HasPrefix(data, []byte("durable")) {
		t.Fatalf("the file was overwritten by another file's records: %q (%v)", data, out)
	}
	if len(stale.recs) != 0 || len(own.recs) != 0 {
		t.Fatal("a crash leaves no unsynced records")
	}
}

// opened creates (or opens) a real file and attaches a descriptor to it the way node.open does.
func opened(t *testing.T, path string, last *fileState) *handle {
	t.Helper()
	return openedWithFlags(t, path, last, 0)
}

func openedWithFlags(t *testing.T, path string, last *fileState, flags int) *handle {
	t.Helper()
	fd, err := syscall.Open(path, syscall.O_RDWR|syscall.O_CREAT|flags, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	var s syscall.Stat_t
	if err := syscall.Fstat(fd, &s); err != nil {
		t.Fatal(err)
	}
	h := &handle{fd: fd, sync: flags&(syscall.O_SYNC|syscall.O_DSYNC) != 0}
	g.attach(h, s.Ino, path, nil, last)
	return h
}

func closed(h *handle) {
	g.released(h)
	syscall.Close(h.fd)
}

func onBooks() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.extraLocked()
}

func TestSynchronousOverwritePreservesPendingWrites(t *testing.T) {
	for _, mode := range []string{"flush", "drop", "torn"} {
		t.Run(mode, func(t *testing.T) {
			control(t)
			g.backing, g.quota = t.TempDir(), 1<<20
			path := filepath.Join(g.backing, "log")
			if err := os.WriteFile(path, []byte("........."), 0o600); err != nil {
				t.Fatal(err)
			}
			buffered := opened(t, path, nil)
			defer closed(buffered)
			durable := openedWithFlags(t, path, nil, syscall.O_DSYNC)
			defer closed(durable)
			ctx := context.Background()
			write := func(h *handle, data string, off int64) {
				t.Helper()
				if n, errno := h.Write(ctx, []byte(data), off); int(n) != len(data) || errno != 0 {
					t.Fatalf("write %q at %d: %d %v", data, off, n, errno)
				}
			}
			write(buffered, "abcdefghi", 0)
			write(buffered, "123", 2)
			write(buffered, "old", 3)
			write(buffered, "XY", 6)
			write(durable, "NEW", 3)
			for _, h := range []*handle{buffered, durable} {
				result, errno := h.Read(ctx, make([]byte, 16), 0)
				if errno != 0 {
					t.Fatal(errno)
				}
				data, status := result.Bytes(nil)
				if !status.Ok() || string(data) != "ab1NEWXYi" {
					t.Errorf("read after synchronous write: %q %v", data, status)
				}
				result.Done()
			}
			if dirty := buffered.st.dirty; dirty != 9 {
				t.Errorf("got %d pending bytes, want 9", dirty)
			}
			want := []byte("...NEW...")
			if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, want) {
				t.Fatalf("before %s: backing %q, %v", mode, data, err)
			}
			if mode == "flush" {
				if errno := buffered.Fsync(ctx, 0); errno != 0 {
					t.Fatal(errno)
				}
				want = []byte("ab1NEWXYi")
			} else {
				out := g.crash(mode, 3)
				kept := out["torn_kept_bytes"].(int64)
				if kept+out["dropped_bytes"].(int64) != 9 || (mode == "drop" && kept != 0) {
					t.Fatalf("unexpected crash accounting: %v", out)
				}
				// Keep a prefix of the remaining bytes in their original write order.
				for i, off := range []int{0, 1, 2, 6, 7, 8, 2, 6, 7}[:kept] {
					want[off] = "abcghi1XY"[i]
				}
			}
			if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, want) || buffered.st.dirty != 0 {
				t.Fatalf("after %s: backing %q, %v, want %q, dirty %d", mode, data, err, want, buffered.st.dirty)
			}
		})
	}
}

func TestSynchronousOverwriteRacingFlush(t *testing.T) {
	control(t)
	g.backing, g.quota = t.TempDir(), 1<<20
	path := filepath.Join(g.backing, "log")
	buffered := opened(t, path, nil)
	defer closed(buffered)
	durable := openedWithFlags(t, path, nil, syscall.O_SYNC)
	defer closed(durable)
	ctx := context.Background()
	for i := range 64 {
		if _, errno := buffered.Write(ctx, []byte("old"), int64(3*i)); errno != 0 {
			t.Fatal(errno)
		}
	}
	// Whichever operation goes first, the synchronous overwrite wins.
	done := make(chan syscall.Errno, 1)
	go func() { done <- buffered.Fsync(ctx, 0) }()
	_, writeErr := durable.Write(ctx, []byte("NEW"), 3*63)
	if errno := <-done; errno != 0 || writeErr != 0 {
		t.Fatalf("fsync: %v, synchronous write: %v", errno, writeErr)
	}
	want := append(bytes.Repeat([]byte("old"), 63), "NEW"...)
	if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, want) || buffered.st.dirty != 0 {
		t.Fatalf("backing %q, %v, dirty %d", data, err, buffered.st.dirty)
	}
}

func TestTruncateRacingFlush(t *testing.T) {
	for _, op := range []string{"setattr", "open"} {
		t.Run(op, func(t *testing.T) {
			control(t)
			g.backing, g.quota = t.TempDir(), 1<<20
			path := filepath.Join(g.backing, "log")
			h := opened(t, path, nil)
			defer closed(h)
			ctx := context.Background()
			for i := range 128 {
				if _, errno := h.Write(ctx, []byte("abc"), int64(i*3)); errno != 0 {
					t.Fatal(errno)
				}
			}
			// A failed truncating open must leave the pending records intact.
			if _, err := g.openBacking(path, syscall.O_TRUNC|syscall.O_CREAT|syscall.O_EXCL|syscall.O_RDWR, 0o600); err != syscall.EEXIST || h.st.dirty != 384 {
				t.Fatalf("exclusive open: %v, dirty %d", err, h.st.dirty)
			}
			done := make(chan syscall.Errno, 1)
			go func() { done <- h.Fsync(ctx, 0) }()
			want := ""
			if op == "open" {
				fd, err := g.openBacking(path, syscall.O_TRUNC|syscall.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				syscall.Close(fd)
			} else {
				want = "ab"
				in := &fuse.SetAttrIn{}
				in.Valid, in.Size = fuse.FATTR_SIZE, uint64(len(want))
				if errno := (&node{}).Setattr(ctx, h, in, &fuse.AttrOut{}); errno != 0 {
					t.Fatal(errno)
				}
			}
			if errno := <-done; errno != 0 {
				t.Fatal(errno)
			}
			if data, err := os.ReadFile(path); err != nil || string(data) != want || h.st.dirty != 0 || h.st.size != int64(len(want)) {
				t.Fatalf("backing %q, %v, size %d, dirty %d", data, err, h.st.size, h.st.dirty)
			}
		})
	}
}

func TestNamelessFileCountsWhileItIsOpen(t *testing.T) {
	for _, reclaim := range []bool{true, false} {
		control(t)
		reclaimUnlinked = reclaim
		t.Cleanup(func() { reclaimUnlinked = false })
		g.backing, g.quota = t.TempDir(), 1<<30
		path := filepath.Join(g.backing, "a")
		h := opened(t, path, nil)
		if n, errno := h.write(context.Background(), make([]byte, 100), 0); n != 100 || errno != 0 {
			t.Fatalf("write: %d %v", n, errno)
		}
		ino := h.st.ino
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		g.detach(ino)
		if g.cached(ino) != nil || len(h.st.recs) != 1 || onBooks() != 100 {
			t.Fatalf("reclaim=%v: after unlink: cached=%v records=%d books=%d", reclaim, g.cached(ino) != nil, len(h.st.recs), onBooks())
		}
		if errno := h.fsync(context.Background(), 0); errno != 0 || onBooks() != 100 {
			t.Fatalf("reclaim=%v: flushed bytes of an open nameless file must stay on the books: %v %d", reclaim, errno, onBooks())
		}
		h.write(context.Background(), make([]byte, 50), 100)
		if onBooks() != 150 {
			t.Fatalf("reclaim=%v: growth after the flush: %d", reclaim, onBooks())
		}
		closed(h)
		want := int64(50) // without --reclaim-unlinked the unsynced bytes stay until the next crash
		if reclaim {
			want = 0
		}
		if onBooks() != want || (reclaim && len(g.orphans) != 0) {
			t.Fatalf("reclaim=%v: after the last close: %d on the books, %d orphans", reclaim, onBooks(), len(g.orphans))
		}
		g.crash("drop", 1)
		if onBooks() != 0 || len(g.orphans) != 0 {
			t.Fatalf("reclaim=%v: after a crash: %d on the books, %d orphans", reclaim, onBooks(), len(g.orphans))
		}
	}
}

func TestOpenThatRacedARemovalSharesTheFilesCache(t *testing.T) {
	control(t)
	reclaimUnlinked = true
	t.Cleanup(func() { reclaimUnlinked = false })
	g.backing, g.quota = t.TempDir(), 1<<30
	path := filepath.Join(g.backing, "a")
	first := opened(t, path, nil)
	first.write(context.Background(), []byte("unsynced"), 0)
	ino := first.st.ino
	// A second open got its backing descriptor, then the name was removed, then it attached.
	fd, err := syscall.Open(path, syscall.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	os.Remove(path)
	second := &handle{fd: fd}
	g.attach(second, ino, path, nil, nil) // before detach: the table still has the cache
	if second.st != first.st {
		t.Fatal("the second descriptor must see what the first one wrote")
	}
	g.detach(ino)
	third := &handle{fd: fd}
	g.attach(third, ino, path, nil, first.st) // after detach: the node remembers the cache
	if third.st != first.st || g.cached(ino) != nil {
		t.Fatal("a descriptor attached after the removal joins the cache the file had, outside the table")
	}
	g.released(third)
	g.released(second)
	if onBooks() != 8 {
		t.Fatalf("still open through the first descriptor: %d on the books", onBooks())
	}
	closed(first)
	syscall.Close(fd)
	if onBooks() != 0 || len(g.orphans) != 0 {
		t.Fatalf("after the last close: %d on the books, %d orphans", onBooks(), len(g.orphans))
	}
	// A file that never had a cache and has no name gets a private one, not one in the table.
	lonely := filepath.Join(g.backing, "b")
	fd2, _ := syscall.Open(lonely, syscall.O_RDWR|syscall.O_CREAT, 0o600)
	var s syscall.Stat_t
	syscall.Fstat(fd2, &s)
	os.Remove(lonely)
	h := &handle{fd: fd2}
	g.attach(h, s.Ino, lonely, nil, nil)
	if g.cached(s.Ino) != nil || !h.st.detached {
		t.Fatal("a nameless file must not be registered under its inode number")
	}
	closed(h)
}

func TestGateReleaseKeepsItsDecisionWhenTheGateIsArmedAgain(t *testing.T) {
	server := control(t)
	body := map[string]any{"ops": []string{"write"}, "path_substr": "/a", "when": "before"}
	for round := 0; round < 50; round++ {
		call(t, server, "POST", "/block", body)
		blocked := held("write", "/a", "before")
		for call(t, server, "GET", "/block", nil)["hit"] != true {
			time.Sleep(time.Millisecond)
		}
		call(t, server, "POST", "/unblock", map[string]any{"abandon": true})
		call(t, server, "POST", "/block", body) // arming again must not turn the abandon into a continue
		if finished, abandoned := returned(blocked); !finished || !abandoned {
			t.Fatalf("round %d: finished=%v abandoned=%v", round, finished, abandoned)
		}
	}
}
