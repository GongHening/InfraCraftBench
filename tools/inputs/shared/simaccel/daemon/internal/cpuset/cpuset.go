// Package cpuset parses lists of CPUs ("0,1,4-7") and pins a process to them.
package cpuset

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// Parse reads a list of CPU numbers and ranges: "0,1,4-7".
func Parse(s string) ([]int, error) {
	var out []int
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		lo, hi, isRange := strings.Cut(part, "-")
		a, err := strconv.Atoi(lo)
		if err != nil || a < 0 {
			return nil, fmt.Errorf("bad cpu list %q", s)
		}
		b := a
		if isRange {
			if b, err = strconv.Atoi(hi); err != nil || b < a {
				return nil, fmt.Errorf("bad cpu list %q", s)
			}
		}
		for c := a; c <= b; c++ {
			out = append(out, c)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("empty cpu list")
	}
	return out, nil
}

func set(cpus []int) (s unix.CPUSet, err error) {
	for _, c := range cpus {
		if c < 0 || c >= len(s)*64 {
			return s, fmt.Errorf("cpu %d is out of range", c)
		}
		s.Set(c)
	}
	return s, nil
}

// Pin restricts every thread of the process to the CPUs and sizes the Go scheduler to them (at least 2 Ps: a wait in a
// system call must not leave the scheduler without one).
func Pin(cpus []int) error {
	s, err := set(cpus)
	if err != nil {
		return err
	}
	for pass := 0; pass < 2; pass++ { // a second pass catches threads created during the first
		ents, err := os.ReadDir("/proc/self/task")
		if err != nil {
			return err
		}
		for _, e := range ents {
			tid, _ := strconv.Atoi(e.Name())
			if err := unix.SchedSetaffinity(tid, &s); err != nil {
				return err
			}
		}
	}
	n := len(cpus)
	if n < 2 {
		n = 2
	}
	runtime.GOMAXPROCS(n)
	return nil
}

// Probe checks that the calling process may run on all of the CPUs: it sets the affinity of a locked probe thread to them and
// puts the thread's mask back. Parse only checks the syntax; a CPU that does not exist, or that the process may not use (a
// cgroup cpuset, a mask it was started with), fails here.
func Probe(cpus []int) error {
	s, err := set(cpus)
	if err != nil {
		return err
	}
	errc := make(chan error, 1)
	go func() {
		runtime.LockOSThread() // the thread is dropped when the goroutine ends: its mask is not given to another goroutine
		var old unix.CPUSet
		if err := unix.SchedGetaffinity(0, &old); err != nil {
			errc <- err
			return
		}
		if err := unix.SchedSetaffinity(0, &s); err != nil {
			errc <- fmt.Errorf("the process cannot run on the cpus %v: %w", cpus, err)
			return
		}
		// the kernel narrows the mask to the CPUs that exist and are allowed; compare what is left
		var got unix.CPUSet
		if err := unix.SchedGetaffinity(0, &got); err != nil {
			errc <- err
			return
		}
		for _, c := range cpus {
			if !got.IsSet(c) {
				errc <- fmt.Errorf("cpu %d is not available to the process", c)
				return
			}
		}
		_ = unix.SchedSetaffinity(0, &old)
		errc <- nil
	}()
	return <-errc
}
