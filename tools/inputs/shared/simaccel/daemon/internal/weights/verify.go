package weights

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"infracraftbench/simaccel/daemon/internal/timing"
)

// The check of the files of a weights directory. Hashing 1.7 GiB takes a few core-seconds, and the daemons of a node
// share two vCPUs that also keep the busy-wait of the Steps: the SHA-256 is computed by a helper process that the daemon starts
// for each check (this binary with the subcommand verify-files, see VerifyMain), at nice 19 and, if the grader says so,
// bound to CPUs of its own (--verify-cpuset). The daemon hands the helper the open descriptor of the directory (descriptor 3)
// and the files to check (standard input) and reads one line of JSON from its standard output. The helper reads every listed
// file once, in full: no sampling.
//
// The helper belongs to the daemon and ends with it (the kernel kills it when the thread of the daemon that started it ends),
// it is the program the daemon was started from even if that file has been replaced since, and it cannot be held by what it is
// asked to read: a listed file that has become a FIFO or a directory is reported, and a check that is not done in time is cut
// off.

// Verifier starts the helper processes of the daemon.
type Verifier struct {
	// Exe is the program to run with the subcommand verify-files (default: the program the daemon is running, from a descriptor
	// that was opened when the process started, so that replacing or deleting its file does not matter).
	Exe string
	// Cpus is a CPU list ("2,3", "4-7") for the helper, or "" to leave it with the CPUs it inherits.
	Cpus string
	// Nice is the niceness of the helper (default 19).
	Nice int
	// Timeout caps one check (default CheckTimeout of the release); the helper is then killed and the check has the verdict
	// WhatTimeout.
	Timeout time.Duration
}

// The time that one check may take by default: what reading the files needs at MinCheckRate, but at least MinCheckTime. The
// 1.7 GiB of the largest model are read from the node's disk in seconds, so a check that is not done after this long is stuck
// rather than slow. It is cut off (the verdict WhatTimeout) because, for as long as it lasts, it holds the device: Steps get BUSY
// and the other calls wait. maxCheckTime keeps the product from overflowing for a manifest of absurd size.
const (
	MinCheckTime = 60 * time.Second
	MinCheckRate = 50_000_000 // bytes per second
	maxCheckTime = 24 * time.Hour
)

// CheckTimeout is how long the check of the files of rel may take when the Verifier has no Timeout of its own.
func CheckTimeout(rel *Release) time.Duration {
	var total uint64
	for _, f := range rel.Files {
		total += f.Bytes
	}
	t := MinCheckTime
	if secs := float64(total) / MinCheckRate; secs > float64(maxCheckTime/time.Second) {
		t = maxCheckTime
	} else if d := time.Duration(secs * float64(time.Second)); d > t {
		t = d
	}
	return t
}

type verifyRequest struct {
	Manifest string `json:"manifest,omitempty"` // base64 of the bytes MANIFEST.json must have; absent: not compared
	Files    []File `json:"files"`
}

// What a VerifyResult that is not OK says went wrong. The helper reports the first four; WhatTimeout is the daemon's own: the
// helper was still at work when the time was up.
const (
	WhatManifest = "manifest" // MANIFEST.json is not the bytes of the release, or is not a regular file
	WhatSize     = "size"     // a file has another size, or could not be read to its end
	WhatSHA256   = "sha256"   // a file has another SHA-256
	WhatMissing  = "missing"  // a listed file is gone, or is not a regular file
	WhatTimeout  = "timeout"  // the check was not done when the time allowed (Verifier.Timeout) was up
)

// VerifyResult is what the helper reports.
type VerifyResult struct {
	OK    bool   `json:"ok"`
	What  string `json:"what,omitempty"` // WhatManifest, WhatSize, WhatSHA256, WhatMissing, WhatTimeout
	File  string `json:"file,omitempty"`
	Bytes uint64 `json:"bytes"` // bytes hashed
	// The scheduling the helper ran under, as it found it on its threads: the lowest niceness of any thread (19 if the helper
	// is nice on all of them) and the CPUs that any thread may run on.
	Nice int    `json:"nice"`
	Cpus string `json:"cpus,omitempty"`
}

// ErrHelper is returned when the helper could not run or did not answer: not a verdict on the files.
var ErrHelper = errors.New("the helper process of the check of the weights failed")

// parentEnv is set in the environment of the helper to the process number of the daemon that starts it (see VerifyMain).
const parentEnv = "SIMACCEL_VERIFY_PARENT"

// Run checks the files of dir against the release: MANIFEST.json must be the bytes rel.Raw if compare is set, and every file of
// rel must have its size and SHA-256. It returns when the helper has answered, or with ErrAborted as soon as state becomes
// timing.Dropped (the helper is killed); the state is polled every few milliseconds. If the helper has not answered when the
// time is up (Timeout) it is killed and the result is the verdict WhatTimeout: the files could not be read in time. An error
// wrapping ErrHelper is a failure of the helper itself (it did not start, did not answer, or died), which says nothing about
// the files.
func (v *Verifier) Run(dir *Dir, rel *Release, compare bool, state *atomic.Int32) (VerifyResult, error) {
	exe, argv0 := v.Exe, ""
	var inherit []*os.File
	if exe == "" {
		if selfExe != nil {
			// the program that is running, as it was when the process started: the helper has this descriptor as number 4
			exe, argv0, inherit = "/proc/self/fd/4", "simaccel-daemon", []*os.File{selfExe}
		} else {
			var err error
			if exe, err = os.Executable(); err != nil {
				return VerifyResult{}, fmt.Errorf("%w: %v", ErrHelper, err)
			}
		}
	}
	nice := v.Nice
	if nice == 0 {
		nice = 19
	}
	timeout := v.Timeout
	if timeout <= 0 {
		timeout = CheckTimeout(rel)
	}
	req := verifyRequest{Files: rel.Files}
	if compare {
		req.Manifest = base64.StdEncoding.EncodeToString(rel.Raw)
	}
	body, _ := json.Marshal(req)
	df, err := dir.File()
	if err != nil {
		return VerifyResult{}, fmt.Errorf("%w: %v", ErrHelper, err)
	}
	defer df.Close()
	args := []string{"verify-files", "--nice", strconv.Itoa(nice)}
	if v.Cpus != "" {
		args = append(args, "--cpus", v.Cpus)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	// Linux ends the helper with the daemon by a signal to a child whose parent has ended (SysProcAttr.Pdeathsig), but the
	// parent it means is the thread that created the child, not the process. This goroutine keeps its thread until the helper
	// has been waited for: the thread must not end before the helper does, or the helper would be killed in the middle of the
	// check.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	cmd := exec.CommandContext(ctx, exe, args...)
	if argv0 != "" {
		cmd.Args[0] = argv0
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	cmd.Stdin = bytes.NewReader(body)
	cmd.ExtraFiles = append([]*os.File{df}, inherit...)
	cmd.Env = []string{"GOMAXPROCS=2", "GOGC=100", parentEnv + "=" + strconv.Itoa(os.Getpid())}
	var out, errb limited
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Start(); err != nil {
		return VerifyResult{}, fmt.Errorf("%w: %v", ErrHelper, err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case werr := <-done:
			if werr != nil {
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					return VerifyResult{What: WhatTimeout}, nil // killed by the context: the time was up
				}
				return VerifyResult{}, fmt.Errorf("%w: %v: %s", ErrHelper, werr, strings.TrimSpace(errb.String()))
			}
			var res VerifyResult
			if err := json.Unmarshal(bytes.TrimSpace(out.Bytes()), &res); err != nil {
				return VerifyResult{}, fmt.Errorf("%w: no answer: %v", ErrHelper, err)
			}
			return res, nil
		case <-tick.C:
			if state != nil && state.Load() == timing.Dropped {
				cancel() // the process is our child: killed by its handle
				<-done
				return VerifyResult{}, ErrAborted
			}
		}
	}
}

// limited keeps the first 4 KiB written to it.
type limited struct{ b bytes.Buffer }

func (l *limited) Write(p []byte) (int, error) {
	if room := 4096 - l.b.Len(); room > 0 {
		if len(p) > room {
			l.b.Write(p[:room])
		} else {
			l.b.Write(p)
		}
	}
	return len(p), nil
}
func (l *limited) Bytes() []byte  { return l.b.Bytes() }
func (l *limited) String() string { return l.b.String() }

// stageEnv is set in the environment of the helper's second stage (see VerifyMain).
const stageEnv = "SIMACCEL_VERIFY_STAGE"

// VerifyMain is the helper process: `simaccel-daemon verify-files [--nice N] [--cpus LIST]`. It returns the exit status.
// Descriptor 3 is the directory; standard input is the request; the answer is one line of JSON on standard output.
//
// The helper ends with the daemon: the environment names the process that started it (parentEnv), and the helper asks Linux to
// kill it when that parent ends and then makes sure that the parent is still the one it was started by, so that a daemon that
// is gone before the request is read leaves no helper behind. The request is made in stage 1 and survives the exec of stage 2.
// A helper started by hand has no such variable and no parent to follow.
//
// The niceness and the CPU mask of Linux belong to a thread, and a new thread gets those of the thread that creates it. The Go
// runtime has started threads before main runs, so setting them here would leave those threads as they were. The helper
// therefore sets them on one thread and starts its own program again on that thread (stage 2, marked by stageEnv): every thread
// of the new process descends from it. If the program cannot start again, the policy is applied to the threads there are.
func VerifyMain(args []string, in io.Reader, out io.Writer, dirFD int) int {
	nice, cpus := 19, ""
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--nice":
			i++
			if i >= len(args) {
				return 2
			}
			n, err := strconv.Atoi(args[i])
			if err != nil || n < 0 || n > 19 {
				return 2
			}
			nice = n
		case "--cpus":
			i++
			if i >= len(args) {
				return 2
			}
			cpus = args[i]
		default:
			return 2
		}
	}
	var set *unix.CPUSet
	if cpus != "" {
		var err error
		if set, err = cpuSet(cpus); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
	}
	parent := 0
	if v := os.Getenv(parentEnv); v != "" {
		var err error
		if parent, err = strconv.Atoi(v); err != nil || parent <= 0 {
			fmt.Fprintln(os.Stderr, "helper: bad", parentEnv)
			return 2
		}
	}
	if os.Getenv(stageEnv) == "" {
		// Stage 1: this thread takes the policy and the program starts again on it. Only a failure comes back here.
		runtime.LockOSThread()
		// The signal belongs to the thread that asks for it, and the program that starts again is this thread: the one the Go
		// runtime made the first thread of the process may not be the one that runs this.
		if !followParent(parent) {
			fmt.Fprintln(os.Stderr, "helper: the daemon that started it is gone")
			return 3
		}
		if err := unix.Setpriority(unix.PRIO_PROCESS, 0, nice); err != nil {
			fmt.Fprintln(os.Stderr, "helper: nice:", err) // the helper is only less polite than asked
		}
		if set != nil {
			if err := unix.SchedSetaffinity(0, set); err != nil {
				fmt.Fprintln(os.Stderr, "cpus:", err) // not CPUs this process may use: no result is better than one from the wrong CPUs
				return 2
			}
		}
		err := syscall.Exec("/proc/self/exe", os.Args, append(os.Environ(), stageEnv+"=1"))
		runtime.UnlockOSThread()
		fmt.Fprintln(os.Stderr, "helper: starting the program again failed:", err)
		policyOnAllThreads(nice, set)
	}
	var req verifyRequest
	dec := json.NewDecoder(io.LimitReader(in, 64<<20))
	if err := dec.Decode(&req); err != nil {
		fmt.Fprintln(os.Stderr, "request:", err)
		return 2
	}
	dir := &Dir{fd: dirFD}
	res := verifyDir(dir, &req)
	res.Nice, res.Cpus = policyOfThreads()
	b, _ := json.Marshal(res)
	fmt.Fprintln(out, string(b))
	return 0
}

// followParent makes the calling thread's process die with its parent, the thread of the daemon that started it, and reports
// whether the parent is still the process that was meant (parent; 0: none was named, nothing to follow). The check comes after
// the request for the signal: if the parent ended before it, there is no signal to wait for, and the process that now owns the
// helper is not the daemon.
func followParent(parent int) bool {
	if parent == 0 {
		return true
	}
	if err := unix.Prctl(unix.PR_SET_PDEATHSIG, uintptr(unix.SIGKILL), 0, 0, 0); err != nil {
		fmt.Fprintln(os.Stderr, "helper: parent death signal:", err) // the helper is only harder to stop than asked
	}
	return unix.Getppid() == parent
}

// taskIDs lists the threads of this process.
func taskIDs() []int {
	ents, err := os.ReadDir("/proc/self/task")
	if err != nil {
		return []int{0}
	}
	var out []int
	for _, e := range ents {
		if id, err := strconv.Atoi(e.Name()); err == nil {
			out = append(out, id)
		}
	}
	return out
}

// policyOnAllThreads is the fallback when the program cannot start again: the policy on every thread that exists now.
func policyOnAllThreads(nice int, set *unix.CPUSet) {
	for _, tid := range taskIDs() {
		_ = unix.Setpriority(unix.PRIO_PROCESS, tid, nice)
		if set != nil {
			_ = unix.SchedSetaffinity(tid, set)
		}
	}
}

// policyOfThreads reports the lowest niceness of the threads of the process and the union of the CPUs they may run on.
func policyOfThreads() (nice int, cpus string) {
	nice = 99
	var union unix.CPUSet
	for _, tid := range taskIDs() {
		if raw, err := os.ReadFile("/proc/self/task/" + strconv.Itoa(tid) + "/stat"); err == nil {
			// pid (comm) state ppid ... : the niceness is field 19, 16 fields after the state that follows the last ")"
			if i := strings.LastIndexByte(string(raw), ')'); i >= 0 {
				if f := strings.Fields(string(raw)[i+1:]); len(f) > 16 {
					if n, err := strconv.Atoi(f[16]); err == nil && n < nice {
						nice = n
					}
				}
			}
		}
		var m unix.CPUSet
		if err := unix.SchedGetaffinity(tid, &m); err == nil {
			for c := 0; c < len(m)*64; c++ {
				if m.IsSet(c) {
					union.Set(c)
				}
			}
		}
	}
	if nice == 99 {
		nice = 0
	}
	return nice, cpuListString(&union)
}

// cpuListString writes a CPU set as a list with ranges: "0-3,8".
func cpuListString(set *unix.CPUSet) string {
	var cpus []int
	for c := 0; c < len(set)*64; c++ {
		if set.IsSet(c) {
			cpus = append(cpus, c)
		}
	}
	sort.Ints(cpus)
	var parts []string
	for i := 0; i < len(cpus); {
		j := i
		for j+1 < len(cpus) && cpus[j+1] == cpus[j]+1 {
			j++
		}
		if j == i {
			parts = append(parts, strconv.Itoa(cpus[i]))
		} else {
			parts = append(parts, fmt.Sprintf("%d-%d", cpus[i], cpus[j]))
		}
		i = j + 1
	}
	return strings.Join(parts, ",")
}

func cpuSet(list string) (*unix.CPUSet, error) {
	var set unix.CPUSet
	for _, part := range strings.Split(list, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		lo, hi, isRange := strings.Cut(part, "-")
		a, err := strconv.Atoi(lo)
		if err != nil || a < 0 {
			return nil, fmt.Errorf("bad cpu list %q", list)
		}
		b := a
		if isRange {
			if b, err = strconv.Atoi(hi); err != nil || b < a {
				return nil, fmt.Errorf("bad cpu list %q", list)
			}
		}
		for c := a; c <= b; c++ {
			set.Set(c)
		}
	}
	if set.Count() == 0 {
		return nil, fmt.Errorf("empty cpu list")
	}
	return &set, nil
}

// hashReader hashes a file that is listed with the size listed, reading one byte more at most: a file that is longer than listed (or
// that someone keeps appending to while it is read, which would hold the check, and the device in its load, until the time limit) is
// seen to be longer after listed+1 bytes and read no further. It returns the SHA-256 in hex and the number of bytes read.
func hashReader(r io.Reader, listed uint64, buf []byte) (sum string, n uint64, err error) {
	h := sha256.New()
	nn, err := io.CopyBuffer(h, io.LimitReader(r, int64(listed)+1), buf)
	return hex.EncodeToString(h.Sum(nil)), uint64(nn), err
}

// verifyDir does the check: the manifest bytes (if the request has them), then every file in the order of the list. A file that
// is not a regular file now (whatever it was when the call was accepted) is missing; none of the opens waits for anything.
func verifyDir(dir *Dir, req *verifyRequest) VerifyResult {
	var res VerifyResult
	if req.Manifest != "" {
		want, err := base64.StdEncoding.DecodeString(req.Manifest)
		if err != nil {
			return VerifyResult{What: WhatManifest}
		}
		got, tooLong, err := dir.readAll(ManifestName, maxManifest)
		if err != nil || tooLong || !bytes.Equal(got, want) {
			return VerifyResult{What: WhatManifest}
		}
	}
	buf := make([]byte, 1<<20)
	for _, f := range req.Files {
		file, size, err := dir.openRegular(f.Name)
		if err != nil {
			return VerifyResult{What: WhatMissing, File: f.Name, Bytes: res.Bytes}
		}
		if uint64(size) != f.Bytes {
			file.Close()
			return VerifyResult{What: WhatSize, File: f.Name, Bytes: res.Bytes}
		}
		sum, n, err := hashReader(file, f.Bytes, buf)
		file.Close()
		res.Bytes += n
		if err != nil || n != f.Bytes {
			return VerifyResult{What: WhatSize, File: f.Name, Bytes: res.Bytes}
		}
		if sum != f.SHA256 {
			return VerifyResult{What: WhatSHA256, File: f.Name, Bytes: res.Bytes}
		}
	}
	res.OK = true
	return res
}
