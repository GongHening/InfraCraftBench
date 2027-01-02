// Operation log and generic operation gate of idfs. Both are off unless --oplog is given or a
// gate is set through POST /block, so the F1 graders see the file system they were validated with.
//
// The log is one JSON object per line: {"seq","t_ns","op","path","pid","tid","errno",...}. t_ns
// is CLOCK_MONOTONIC of this host, path is relative to the volume root with a leading slash, tid
// is the thread that issued the request and pid its process (0 when the kernel gives none). A driver that mounts the volume for a system under test
// derives flush, publication, cleanup and restore-read evidence from it.
//
// A gate blocks the n-th operation that matches it, before or after the operation takes effect,
// until POST /unblock. Unlike the crash checkpoint of POST /arm it does not model a power cut:
// a released operation continues normally unless the release asks to abandon it. The driver uses
// it to stop a process at an observed phase (first checkpoint write, shard fsync, publication
// rename, ...) and to deliver a signal there instead of at an arbitrary time. POST /delay adds a
// latency to chosen operations for a limited time.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

func monoNS() int64 {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		return 0
	}
	return ts.Nano()
}

func callerPid(ctx context.Context) uint32 {
	if c, ok := fuse.FromContext(ctx); ok && c != nil {
		return c.Pid
	}
	return 0
}

type opLog struct {
	mu          sync.Mutex
	file        *os.File
	seq         int64
	writeHashes bool
}

var (
	ops       *opLog       // nil unless --oplog
	handleSeq atomic.Int64 // identifies an open file between its open and release records
	tgids     sync.Map     // thread id -> process id of callers already seen

	reclaimUnlinked bool // --reclaim-unlinked
)

// processOf maps the calling thread (FUSE reports a thread id) to its process id. The kernel hands
// a thread id out again once its thread is gone, so a remembered answer is believed only while
// that thread still exists in that process; when the thread is gone and nothing else has its
// number, the request came from the process last seen under it.
func processOf(tid uint32) uint32 {
	if tid == 0 {
		return 0
	}
	name := strconv.FormatUint(uint64(tid), 10)
	known, seen := tgids.Load(tid)
	if seen {
		if _, err := os.Stat("/proc/" + strconv.FormatUint(uint64(known.(uint32)), 10) + "/task/" + name); err == nil {
			return known.(uint32)
		}
	}
	if data, err := os.ReadFile("/proc/" + name + "/status"); err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "Tgid:") {
				if n, err := strconv.ParseUint(strings.TrimSpace(line[5:]), 10, 32); err == nil {
					tgids.Store(tid, uint32(n))
					return uint32(n)
				}
			}
		}
	}
	if seen {
		return known.(uint32)
	}
	return 0
}

// volumePath turns a backing path into the path the mount shows.
func volumePath(backingPath string) string {
	rel := strings.TrimPrefix(backingPath, g.backing)
	if rel == "" {
		return "/"
	}
	if !strings.HasPrefix(rel, "/") {
		rel = "/" + rel
	}
	return rel
}

// Only successful bytes can prove what reached a particular file offset.
// Failed operations retain the size of the attempted request.
func recordWrite(ctx context.Context, path string, errno syscall.Errno, handleID, off int64, data []byte, n uint32) {
	if errno == 0 {
		data = data[:n]
		if ops.writeHashes {
			digest := sha256.Sum256(data)
			record(ctx, "write", path, errno, "h", handleID, "off", off, "len", len(data), "sha256", hex.EncodeToString(digest[:]))
			return
		}
	}
	record(ctx, "write", path, errno, "h", handleID, "off", off, "len", len(data))
}

// record appends one operation. kv are alternating keys and values of extra members.
func record(ctx context.Context, op, backingPath string, errno syscall.Errno, kv ...any) {
	if ops == nil {
		return
	}
	tid := callerPid(ctx)
	entry := map[string]any{"op": op, "path": volumePath(backingPath),
		"tid": tid, "pid": processOf(tid), "errno": int(errno)}
	for i := 0; i+1 < len(kv); i += 2 {
		entry[kv[i].(string)] = kv[i+1]
	}
	ops.mu.Lock()
	// Stamped under the lock that orders the log: a reader may then take the order of the lines for
	// the order of the times. Stamped before it, two concurrent operations could be written in one
	// order and dated in the other.
	entry["t_ns"] = monoNS()
	entry["seq"] = ops.seq
	ops.seq++
	line, _ := json.Marshal(entry)
	ops.file.Write(append(line, '\n'))
	ops.mu.Unlock()
}

// gateState is the single armed gate (the driver needs one stop point at a time).
type gateState struct {
	mu          sync.Mutex
	active      bool
	ops         map[string]bool
	substr      string
	notSubstr   string
	exact       bool // the path must equal substr instead of containing it
	when        string
	nth, seen   int
	priorOps    map[string]bool
	priorSubstr string
	priorExact  bool
	priorSeen   bool
	hit         bool
	hitOp       string
	hitPath     string
	hitPid      uint32
	hitNS       int64
	release     *gateRelease
}

// gateRelease is one release of a held operation. The decision travels with it: a gate armed right
// after the release must not change what the released operation is told.
type gateRelease struct {
	done    chan struct{}
	abandon bool // set before done is closed
}

var gate gateState

func toSet(names []string) map[string]bool {
	set := map[string]bool{}
	for _, n := range names {
		set[n] = true
	}
	return set
}

// pass is called by every traced operation, once before and once after it takes effect. It
// returns true when the operation was stopped and its release asked to abandon it.
func pass(ctx context.Context, op, backingPath, when string) bool {
	if when == "before" {
		throttle(op)
	}
	path := volumePath(backingPath)
	gate.mu.Lock()
	if !gate.active || gate.hit {
		gate.mu.Unlock()
		return false
	}
	if !gate.priorSeen && when == "after" && gate.priorOps[op] && matches(path, gate.priorSubstr, gate.priorExact) {
		// The precondition counts once the earlier operation has taken effect.
		gate.priorSeen = true
		gate.mu.Unlock()
		return false
	}
	if !gate.priorSeen || !gate.ops[op] || gate.when != when || !matches(path, gate.substr, gate.exact) ||
		(gate.notSubstr != "" && strings.Contains(path, gate.notSubstr)) {
		gate.mu.Unlock()
		return false
	}
	gate.seen++
	if gate.seen < gate.nth {
		gate.mu.Unlock()
		return false
	}
	gate.hit, gate.hitOp, gate.hitPath, gate.hitPid, gate.hitNS = true, op, path, processOf(callerPid(ctx)), monoNS()
	release := gate.release
	gate.mu.Unlock()
	record(ctx, "gate_hit", backingPath, 0, "gated_op", op, "when", when)
	<-release.done
	return release.abandon
}

func matches(path, pattern string, exact bool) bool {
	if exact {
		return path == pattern
	}
	return strings.Contains(path, pattern)
}

// slow is an optional latency added to matching operations for a limited time. It widens the
// window in which a state that the system under test must persist is still observable.
var slow struct {
	active atomic.Bool // no control lock on the read path unless a delay is configured
	mu     sync.Mutex
	ops    map[string]bool
	delay  time.Duration
	until  time.Time
}

func throttle(op string) {
	if !slow.active.Load() {
		return
	}
	slow.mu.Lock()
	delay := time.Duration(0)
	if !time.Now().Before(slow.until) {
		slow.active.Store(false)
	} else if slow.ops[op] {
		delay = slow.delay
	}
	slow.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
}

func gateStatus() map[string]any {
	gate.mu.Lock()
	defer gate.mu.Unlock()
	return map[string]any{"active": gate.active, "hit": gate.hit, "op": gate.hitOp, "path": gate.hitPath,
		"pid": gate.hitPid, "t_ns": gate.hitNS, "seen": gate.seen, "prior_seen": gate.priorSeen}
}

func registerGate(mux *http.ServeMux, auth func(http.HandlerFunc) http.HandlerFunc, reply func(http.ResponseWriter, any)) {
	mux.HandleFunc("POST /block", auth(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Ops           []string `json:"ops"`
			PathSubstr    string   `json:"path_substr"`
			PathNotSubstr string   `json:"path_not_substr"`
			Exact         bool     `json:"exact"`
			When          string   `json:"when"`
			Nth           int      `json:"nth"`
			Prior         *struct {
				Ops        []string `json:"ops"`
				PathSubstr string   `json:"path_substr"`
				Exact      bool     `json:"exact"`
			} `json:"prior"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Ops) == 0 {
			http.Error(w, "ops required", 400)
			return
		}
		if req.When != "after" {
			req.When = "before"
		}
		gate.mu.Lock()
		if gate.active && gate.release != nil && !gate.released() {
			close(gate.release.done) // never leave an operation of an earlier gate blocked
		}
		gate.active, gate.ops, gate.substr, gate.notSubstr = true, toSet(req.Ops), req.PathSubstr, req.PathNotSubstr
		gate.when, gate.nth, gate.seen, gate.exact = req.When, max(1, req.Nth), 0, req.Exact
		gate.priorOps, gate.priorSubstr, gate.priorExact, gate.priorSeen = nil, "", false, true
		if req.Prior != nil && len(req.Prior.Ops) > 0 {
			gate.priorOps, gate.priorSubstr, gate.priorSeen = toSet(req.Prior.Ops), req.Prior.PathSubstr, false
			gate.priorExact = req.Prior.Exact
		}
		gate.hit, gate.hitOp, gate.hitPath, gate.hitPid, gate.hitNS = false, "", "", 0, 0
		gate.release = &gateRelease{done: make(chan struct{})}
		gate.mu.Unlock()
		reply(w, gateStatus())
	}))
	mux.HandleFunc("POST /unblock", auth(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Abandon bool `json:"abandon"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		gate.mu.Lock()
		if gate.active && gate.release != nil && !gate.released() {
			gate.release.abandon = req.Abandon
			close(gate.release.done)
		}
		gate.active = false
		gate.mu.Unlock()
		reply(w, gateStatus())
	}))
	mux.HandleFunc("GET /block", auth(func(w http.ResponseWriter, r *http.Request) {
		reply(w, gateStatus())
	}))
	mux.HandleFunc("POST /delay", auth(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Ops        []string `json:"ops"`
			Ms         int64    `json:"ms"`
			DurationMs int64    `json:"duration_ms"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		slow.mu.Lock()
		slow.ops, slow.delay = toSet(req.Ops), time.Duration(req.Ms)*time.Millisecond
		slow.until = time.Now().Add(time.Duration(req.DurationMs) * time.Millisecond)
		slow.active.Store(len(req.Ops) > 0 && req.Ms > 0 && req.DurationMs > 0)
		slow.mu.Unlock()
		reply(w, map[string]any{"ops": req.Ops, "ms": req.Ms, "duration_ms": req.DurationMs})
	}))
}

// released reports whether the gate's channel is already closed; the caller holds gate.mu.
func (s *gateState) released() bool {
	select {
	case <-s.release.done:
		return true
	default:
		return false
	}
}
