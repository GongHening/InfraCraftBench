// Package clockskew injects a per-process CLOCK_REALTIME offset into a Linux
// process by rewriting its vDSO time functions through ptrace (spec §19.4).
// It stops every thread of the target, allocates a page in the
// target via an injected mmap, writes small x86-64 replacements for
// __vdso_clock_gettime / __vdso_gettimeofday / __vdso_time that perform the
// real syscall and add an offset to the CLOCK_REALTIME family, and redirects
// the vDSO entries to them. ptrace writes copy-on-write the private vDSO
// mapping, so only the target process (all its threads) is affected; other
// processes, other nodes, CLOCK_MONOTONIC and CLOCK_BOOTTIME are not.
//
// Only linux/amd64 is supported; on other platforms Apply and Probe return
// ErrUnsupported.
package clockskew

import "errors"

// ErrUnsupported is returned by Apply/Probe on non-amd64 or non-Linux builds.
var ErrUnsupported = errors.New("clockskew: only supported on linux/amd64")

// Report describes the hook state of a process after Apply or Probe.
type Report struct {
	PID            int      `json:"pid"`
	Patched        bool     `json:"patched"`                   // hooks are installed (now or already)
	FreshInstall   bool     `json:"fresh_install,omitempty"`   // this Apply injected the page
	OffsetNs       int64    `json:"offset_ns"`                 // offset now in effect
	PageAddr       uint64   `json:"page_addr,omitempty"`       // injected page base in the target
	Calls          uint64   `json:"calls"`                     // times a patched function ran (verification)
	Symbols        []string `json:"symbols,omitempty"`         // vDSO symbols found
	ThreadsStopped int      `json:"threads_stopped,omitempty"` // threads stopped during Apply
	StopMs         float64  `json:"stop_ms,omitempty"`         // how long Apply held the target stopped
	Err            string   `json:"error,omitempty"`           // set by callers when Apply/Probe failed for this pid
}
