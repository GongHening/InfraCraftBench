//go:build linux && amd64

package clockskew

import (
	"encoding/binary"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

// mmap arguments for the injected RWX page.
const (
	protRWX    = 0x7  // PROT_READ|PROT_WRITE|PROT_EXEC
	mapPrivAno = 0x22 // MAP_PRIVATE|MAP_ANONYMOUS
)

func memPath(pid int) string { return fmt.Sprintf("/proc/%d/mem", pid) }

func readMem(pid int, addr uint64, n int) ([]byte, error) {
	f, err := os.OpenFile(memPath(pid), os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, n)
	if _, err := f.ReadAt(buf, int64(addr)); err != nil {
		return nil, err
	}
	return buf, nil
}

// writeMemForce writes to the target through /proc/pid/mem, which uses
// FOLL_FORCE and so copies-on-write a read-only private page (the vDSO) and
// writes a writable one (the injected page) all the same.
func writeMemForce(pid int, addr uint64, data []byte) error {
	f, err := os.OpenFile(memPath(pid), os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.WriteAt(data, int64(addr)); err != nil {
		return err
	}
	return nil
}

// stopAll SEIZEs and INTERRUPTs every thread of pid and waits for each to stop,
// rescanning /proc/pid/task so threads spawned mid-stop are also caught. It
// must run on the calling (locked) OS thread; that thread is the ptrace tracer.
func stopAll(pid int) ([]int, error) {
	seized := map[int]bool{}
	for pass := 0; pass < 16; pass++ {
		ents, err := os.ReadDir(fmt.Sprintf("/proc/%d/task", pid))
		if err != nil {
			return keys(seized), fmt.Errorf("read task dir: %w", err)
		}
		added := false
		for _, e := range ents {
			tid, err := strconv.Atoi(e.Name())
			if err != nil || seized[tid] {
				continue
			}
			if err := unix.PtraceSeize(tid); err != nil {
				if err == unix.ESRCH {
					continue // thread exited between readdir and seize
				}
				return keys(seized), fmt.Errorf("seize tid %d: %w", tid, err)
			}
			seized[tid] = true
			added = true
			if err := unix.PtraceInterrupt(tid); err != nil && err != unix.ESRCH {
				return keys(seized), fmt.Errorf("interrupt tid %d: %w", tid, err)
			}
		}
		if !added {
			break
		}
	}
	for tid := range seized {
		if err := waitStop(tid); err != nil {
			delete(seized, tid) // thread is gone; drop it
		}
	}
	tids := keys(seized)
	if len(tids) == 0 {
		return nil, fmt.Errorf("no live threads for pid %d", pid)
	}
	return tids, nil
}

// waitStop waits until tid is in a ptrace-stop (or reports its exit).
func waitStop(tid int) error {
	for {
		var ws unix.WaitStatus
		w, err := unix.Wait4(tid, &ws, unix.WALL, nil)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return err
		}
		if w != tid {
			continue
		}
		if ws.Exited() || ws.Signaled() {
			return fmt.Errorf("tid %d terminated", tid)
		}
		if ws.Stopped() {
			return nil
		}
	}
}

func detachAll(tids []int) {
	for _, tid := range tids {
		_ = unix.PtraceDetach(tid) // ESRCH if already gone; harmless
	}
}

// injectMmap runs one mmap syscall in the (stopped) executor thread by pointing
// RIP at a syscall instruction inside the vDSO, single-stepping, and restoring
// the saved registers. Returns the address of the new RWX page.
func injectMmap(tid int, info *vdsoInfo) (uint64, error) {
	var saved unix.PtraceRegs
	if err := unix.PtraceGetRegs(tid, &saved); err != nil {
		return 0, fmt.Errorf("getregs: %w", err)
	}
	work := saved
	work.Rax = sysMmap
	work.Rdi = 0          // addr = NULL
	work.Rsi = pageSize   // length
	work.Rdx = protRWX    // prot
	work.R10 = mapPrivAno // flags
	work.R8 = ^uint64(0)  // fd = -1
	work.R9 = 0           // offset
	work.Rip = info.syscallAddr
	work.Orig_rax = ^uint64(0) // not a restartable syscall-enter
	if err := unix.PtraceSetRegs(tid, &work); err != nil {
		return 0, fmt.Errorf("setregs: %w", err)
	}
	if err := unix.PtraceSingleStep(tid); err != nil {
		return 0, fmt.Errorf("singlestep: %w", err)
	}
	if err := waitStop(tid); err != nil {
		return 0, fmt.Errorf("wait after mmap: %w", err)
	}
	var after unix.PtraceRegs
	if err := unix.PtraceGetRegs(tid, &after); err != nil {
		return 0, fmt.Errorf("getregs after: %w", err)
	}
	page := after.Rax
	if err := unix.PtraceSetRegs(tid, &saved); err != nil {
		return 0, fmt.Errorf("restore regs: %w", err)
	}
	if int64(page) < 0 && int64(page) > -4096 {
		return 0, fmt.Errorf("mmap in target failed: errno %d", -int64(page))
	}
	if page == 0 || page%pageSize != 0 {
		return 0, fmt.Errorf("mmap returned bad address %#x", page)
	}
	return page, nil
}

func symbolList(info *vdsoInfo) []string {
	var out []string
	for name := range info.sym {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// Apply shifts CLOCK_REALTIME (and CLOCK_REALTIME_COARSE, CLOCK_TAI) of pid by
// offsetNs. The first call injects the hooks; later calls just rewrite the
// offset word. offsetNs == 0 restores real time while keeping the hooks.
func Apply(pid int, offsetNs int64) (Report, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	start := time.Now()
	rep := Report{PID: pid, OffsetNs: offsetNs}

	tids, err := stopAll(pid)
	if err != nil {
		return rep, err
	}
	defer detachAll(tids)
	rep.ThreadsStopped = len(tids)

	info, err := parseVDSO(pid)
	if err != nil {
		return rep, err
	}
	rep.Symbols = symbolList(info)

	// Already patched? Detect our absolute jump at the clock_gettime entry.
	entry := info.sym["clock_gettime"]
	if head, err := readMem(pid, entry, 12); err == nil &&
		head[0] == 0x48 && head[1] == 0xb8 && head[10] == 0xff && head[11] == 0xe0 {
		page := binary.LittleEndian.Uint64(head[2:10]) &^ uint64(pageSize-1)
		if mg, err := readMem(pid, page+offMagic, 8); err == nil &&
			binary.LittleEndian.Uint64(mg) == magic {
			var w [8]byte
			binary.LittleEndian.PutUint64(w[:], uint64(offsetNs))
			if err := writeMemForce(pid, page+offOffset, w[:]); err != nil {
				return rep, fmt.Errorf("update offset: %w", err)
			}
			rep.Patched = true
			rep.PageAddr = page
			rep.Calls = readU64(pid, page+offCount)
			rep.StopMs = sinceMs(start)
			return rep, nil
		}
	}

	// Fresh install: allocate a page, write the replacements, redirect entries.
	execTid := tids[0]
	for _, t := range tids {
		if t == pid {
			execTid = t // prefer the thread-group leader
		}
	}
	page, err := injectMmap(execTid, info)
	if err != nil {
		return rep, err
	}
	built := buildPage(page, offsetNs)
	if err := writeMemForce(pid, page, built.page); err != nil {
		return rep, fmt.Errorf("write injected page: %w", err)
	}
	for addr, name := range info.uniqueEntries() {
		target := page + uint64(built.funcOff[name])
		if _, err := writeVDSO(pid, addr, patchJump(target)); err != nil {
			return rep, fmt.Errorf("patch entry %#x: %w", addr, err)
		}
	}
	rep.Patched = true
	rep.FreshInstall = true
	rep.PageAddr = page
	rep.Calls = readU64(pid, page+offCount)
	rep.StopMs = sinceMs(start)
	return rep, nil
}

// Probe reports the current hook state of pid without stopping it (reads are
// allowed on a running tracee we have ptrace rights over). Patched is false if
// the process has no vDSO hooks.
func Probe(pid int) (Report, error) {
	rep := Report{PID: pid}
	info, err := parseVDSO(pid)
	if err != nil {
		return rep, err
	}
	rep.Symbols = symbolList(info)
	entry := info.sym["clock_gettime"]
	head, err := readMem(pid, entry, 12)
	if err != nil {
		return rep, err
	}
	if !(head[0] == 0x48 && head[1] == 0xb8 && head[10] == 0xff && head[11] == 0xe0) {
		return rep, nil // not patched
	}
	page := binary.LittleEndian.Uint64(head[2:10]) &^ uint64(pageSize-1)
	mg, err := readMem(pid, page+offMagic, 8)
	if err != nil || binary.LittleEndian.Uint64(mg) != magic {
		return rep, nil
	}
	rep.Patched = true
	rep.PageAddr = page
	rep.OffsetNs = int64(readU64(pid, page+offOffset))
	rep.Calls = readU64(pid, page+offCount)
	return rep, nil
}

func writeVDSO(pid int, addr uint64, data []byte) (int, error) {
	return unix.PtracePokeText(pid, uintptr(addr), data)
}

func readU64(pid int, addr uint64) uint64 {
	b, err := readMem(pid, addr, 8)
	if err != nil {
		return 0
	}
	return binary.LittleEndian.Uint64(b)
}

func keys(m map[int]bool) []int {
	out := make([]int, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Ints(out)
	return out
}

func sinceMs(t time.Time) float64 { return float64(time.Since(t).Microseconds()) / 1000 }
