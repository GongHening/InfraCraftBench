// Package timing is the clock and the timer of the daemon: CLOCK_MONOTONIC in nanoseconds, the thread CPU clock,
// and the wait with which a Step holds its reply until the end of its modelled time (spec 19.1, DESIGN.md section 8).
//
// The wait runs in a goroutine that is locked to its OS thread. The thread's timer slack is set to 1 ns
// (PR_SET_TIMERSLACK is a per-thread attribute, which is why the goroutine is locked), it sleeps in ppoll until
// SpinWindow before the deadline, and then busy-waits on the clock. Go's own timers cannot be used for this: they
// are served by the scheduler's threads, which have the default slack of 50 us, and by an epoll with millisecond
// resolution.
package timing

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

// SpinWindow is how long before the deadline the sleeper wakes up to busy-wait (200 us, spec 19.1).
const SpinWindow = 200_000

var (
	base time.Time
	off  int64 // CLOCK_MONOTONIC - (time.Since(base)) in ns
)

func init() {
	// Go's monotonic reading and CLOCK_MONOTONIC are the same clock (the runtime reads it through the vDSO) with a
	// different origin. time.Since is a vDSO read (about 25 ns); unix.ClockGettime is a system call. Find the offset
	// with the tightest bracket of 200 tries.
	base = time.Now()
	best := int64(1 << 62)
	for i := 0; i < 200; i++ {
		var a, b unix.Timespec
		s0 := int64(time.Since(base))
		_ = unix.ClockGettime(unix.CLOCK_MONOTONIC, &a)
		s1 := int64(time.Since(base))
		_ = unix.ClockGettime(unix.CLOCK_MONOTONIC, &b)
		_ = b
		// a was read between s0 and s1
		if w := s1 - s0; w < best {
			best = w
			off = a.Nano() - (s0+s1)/2
		}
	}
}

// Now returns CLOCK_MONOTONIC in nanoseconds.
func Now() int64 { return off + int64(time.Since(base)) }

// SyscallNow reads CLOCK_MONOTONIC with the system call (for checks of Now).
func SyscallNow() int64 {
	var ts unix.Timespec
	_ = unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts)
	return ts.Nano()
}

// ThreadCPU returns the CPU time of the calling OS thread (CLOCK_THREAD_CPUTIME_ID) in nanoseconds. The caller
// must keep its goroutine on one thread (runtime.LockOSThread) for the difference of two readings to mean anything.
func ThreadCPU() int64 {
	var ts unix.Timespec
	_ = unix.ClockGettime(unix.CLOCK_THREAD_CPUTIME_ID, &ts)
	return ts.Nano()
}

// SetSlack sets the timer slack of the calling thread in nanoseconds (one system call). 0 restores the thread's
// default.
func SetSlack(ns uint64) { _ = unix.Prctl(unix.PR_SET_TIMERSLACK, uintptr(ns), 0, 0, 0) }

// SetSlack1ns sets the timer slack of the calling thread to 1 ns.
func SetSlack1ns() { SetSlack(1) }

// Slack reads the timer slack of the calling thread in nanoseconds (0 if the kernel does not tell).
func Slack() uint32 {
	v, err := unix.PrctlRetInt(unix.PR_GET_TIMERSLACK, 0, 0, 0, 0)
	if err != nil {
		return 0
	}
	return uint32(v)
}

// Wake is what wakes up a sleeper before its time: an eventfd that the owner of the wait signals. Signal and Close may be called
// from any goroutine, also at the same time and after Close (a Signal after Close does nothing, so it cannot write to a descriptor
// that something else has been given since); the sleeper is the owner's.
type Wake struct {
	mu sync.Mutex // guards fd against Signal and Close
	fd int
}

func NewWake() (*Wake, error) {
	fd, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil {
		return nil, err
	}
	return &Wake{fd: fd}, nil
}

// Signal wakes the sleeper; it is safe from any goroutine, and does nothing once the Wake is closed.
func (w *Wake) Signal() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.fd < 0 {
		return
	}
	var one = [8]byte{1}
	_, _ = unix.Write(w.fd, one[:])
}

func (w *Wake) Close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.fd >= 0 {
		_ = unix.Close(w.fd)
		w.fd = -1
	}
}

// sleep blocks in ppoll for at most d nanoseconds (d < 0: until signalled); it clears the eventfd if it fired.
func (w *Wake) sleep(d int64) {
	w.mu.Lock()
	fd := w.fd
	w.mu.Unlock()
	if fd < 0 {
		return // closed: there is nothing to wait on (the owner closes it only when it no longer sleeps)
	}
	fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	var tp *unix.Timespec
	var ts unix.Timespec
	if d >= 0 {
		ts = unix.NsecToTimespec(d)
		tp = &ts
	}
	n, err := unix.Ppoll(fds, tp, nil)
	if err == nil && n > 0 && fds[0].Revents&unix.POLLIN != 0 {
		var buf [8]byte
		_, _ = unix.Read(fd, buf[:])
	}
	// EINTR (a Go preemption signal) and a timeout both return to the caller, which recomputes the remaining time
}

// State of an operation as the sleeper sees it.
const (
	Running int32 = 0 // wait for the deadline
	Hung    int32 = 1 // do not complete: wait until the state changes
	Dropped int32 = 2 // stop waiting at once (Reset or a device fault)
)

// Result of Until.
type Result struct {
	Aborted bool  // the state became Dropped
	TWake   int64 // when the wait came within the spin window of the deadline (or passed it)
	TEnd    int64 // when the wait ended
	Spun    bool  // the busy-wait ran
	SpinCPU int64 // thread CPU time of the busy-wait, ns
	CPU     int64 // thread CPU time of the whole call (the busy-wait included), ns; 0 if the thread clock is not read
}

// Until waits for the deadline (CLOCK_MONOTONIC ns), or for the state to become Dropped. It locks the calling
// goroutine to its thread for the duration. spin is the busy-wait window before the deadline (SpinWindow for a
// Step; 0 for a wait that does not need microseconds). A deadline in the past is already over.
func Until(deadline int64, w *Wake, state *atomic.Int32, spin int64) (r Result) {
	return until(deadline, w, state, spin, false)
}

// UntilCPU is Until that also measures the thread CPU time of the call (Result.CPU): the clock is read once on entry
// and once on exit (on a busy-wait it has just been read).
func UntilCPU(deadline int64, w *Wake, state *atomic.Int32, spin int64) (r Result) {
	return until(deadline, w, state, spin, true)
}

func until(deadline int64, w *Wake, state *atomic.Int32, spin int64, measure bool) (r Result) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	SetSlack1ns()
	var cpu0, cpuLast int64
	if measure {
		cpu0 = ThreadCPU()
		cpuLast = -1
		defer func() {
			if cpuLast < 0 {
				cpuLast = ThreadCPU()
			}
			r.CPU = cpuLast - cpu0
		}()
	}
	woke := false
	for {
		switch state.Load() {
		case Dropped:
			r.Aborted = true
			r.TEnd = Now()
			return
		case Hung:
			w.sleep(-1)
			cpuLast = -1 // the thread ran again: the last reading is stale
			continue
		}
		now := Now()
		rem := deadline - now
		if rem <= 0 {
			if !woke {
				r.TWake = now
			}
			r.TEnd = now
			return
		}
		if rem > spin {
			w.sleep(rem - spin)
			continue
		}
		// inside the spin window
		if !woke {
			woke = true
			r.TWake = now
		}
		c0 := ThreadCPU()
		r.Spun = true
		for Now() < deadline {
			if state.Load() != Running {
				break
			}
		}
		cpuLast = ThreadCPU()
		r.SpinCPU += cpuLast - c0
	}
}

// UntilTarget is Until for a deadline that may move: the target is read again every time the sleeper wakes, and Wake.Signal wakes
// it early, so that a deadline that is moved earlier or later takes effect. The wait of a transfer uses it (the fabric can move
// the end of a transfer up when one ahead of it is dropped). The state works as in Until; Hung is treated as Running (a hung
// device does not stop its link).
func UntilTarget(target *atomic.Int64, w *Wake, state *atomic.Int32, spin int64) (r Result) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	SetSlack1ns()
	woke := false
	for {
		if state.Load() == Dropped {
			r.Aborted = true
			r.TEnd = Now()
			return
		}
		deadline := target.Load()
		now := Now()
		rem := deadline - now
		if rem <= 0 {
			if !woke {
				r.TWake = now
			}
			r.TEnd = now
			return
		}
		if rem > spin {
			w.sleep(rem - spin)
			continue
		}
		if !woke {
			woke = true
			r.TWake = now
		}
		c0 := ThreadCPU()
		r.Spun = true
		for Now() < deadline {
			if state.Load() == Dropped || target.Load() != deadline {
				break
			}
		}
		r.SpinCPU += ThreadCPU() - c0
	}
}

// Plain waits for the deadline with clock_nanosleep and no busy-wait, the way an ordinary sleep would (the baseline
// of the timer check; the caller sets the slack of its locked thread). It returns the time at which it returned.
func Plain(deadline int64) int64 {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	for {
		rem := deadline - Now()
		if rem <= 0 {
			return Now()
		}
		ts := unix.NsecToTimespec(rem)
		_ = unix.ClockNanosleep(unix.CLOCK_MONOTONIC, 0, &ts, nil)
	}
}
