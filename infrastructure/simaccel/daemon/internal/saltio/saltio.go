// Package saltio reads the salt of a run from a file descriptor and protects the process that holds it. The daemons and the
// fabric share it: the salt reaches a process through a descriptor, never through the command line or the environment.
package saltio

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sys/unix"
)

const (
	saltMaxRead  = 128             // more than this is not a salt
	saltIdleStop = 2 * time.Second // silence after which a salt that is complete as it stands is taken
)

// ProtectSecrets keeps the run salt out of core files and away from other processes of the same user: RLIMIT_CORE is set
// to 0 (soft and hard) and the dumpable flag is cleared, so that no core dump of any kind is written (the limit alone
// would not stop one that a piped core_pattern hands to a helper, which only receives the limit) and /proc/PID/mem and
// ptrace refuse a process without privilege over this one. A privileged process can still read the memory, and swap can
// hold pages. It is a variable so that the tests can see that nothing is read when it fails.
var ProtectSecrets = ProtectNow

// ProtectNow is the protection itself (ProtectSecrets is the variable that tests replace).
func ProtectNow() error {
	if err := unix.Setrlimit(unix.RLIMIT_CORE, &unix.Rlimit{Cur: 0, Max: 0}); err != nil {
		return fmt.Errorf("RLIMIT_CORE: %w", err)
	}
	if err := unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0); err != nil {
		return fmt.Errorf("PR_SET_DUMPABLE: %w", err)
	}
	return nil
}

// ReadRun protects the process (ProtectSecrets) and then reads the run salt from the descriptor. It fails closed: when
// the process cannot be protected the descriptor is neither read nor closed, and the caller ends the process.
func ReadRun(fd int) ([16]byte, error) {
	if err := ProtectSecrets(); err != nil {
		return [16]byte{}, fmt.Errorf("cannot protect the run salt in this process: %w", err)
	}
	return Read(fd)
}

// Read reads the run salt from a file descriptor and closes it. The salt is 16 raw bytes or 32 hex digits (with
// white space around them). It may arrive in several writes, and the writer may or may not close its end: the reader
// takes what has arrived at the end of the file, at a line end after 32 hex digits, or after a pause of two seconds
// (a writer that holds the pipe open and sent no line end: a grader should close the descriptor, or end the salt with a
// newline, and then the daemon does not wait). A single read() would take the first half of a salt that was written in
// two parts, 16 hex digits, for a whole raw salt.
func Read(fd int) ([16]byte, error) { return ReadIdle(fd, saltIdleStop) }

// ReadIdle is Read with the pause after which a salt that is complete as it stands is taken (the tests shorten it).
func ReadIdle(fd int, idle time.Duration) (salt [16]byte, err error) {
	defer unix.Close(fd)
	var buf [saltMaxRead + 1]byte
	defer func() {
		for i := range buf {
			buf[i] = 0
		}
	}()
	n := 0
	for n < len(buf) {
		timeout := -1 // nothing yet: wait as long as it takes
		if n > 0 {
			timeout = int(idle / time.Millisecond)
		}
		pfd := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		r, e := unix.Poll(pfd, timeout)
		if errors.Is(e, unix.EINTR) {
			continue
		}
		if e != nil {
			return salt, fmt.Errorf("--salt-fd %d: %v", fd, e)
		}
		if r == 0 {
			break
		}
		m, e := unix.Read(fd, buf[n:])
		if errors.Is(e, unix.EINTR) || errors.Is(e, unix.EAGAIN) {
			continue
		}
		if e != nil {
			return salt, fmt.Errorf("--salt-fd %d: %v", fd, e)
		}
		if m == 0 { // end of file
			break
		}
		n += m
		if endsHexLine(buf[:n]) {
			break
		}
	}
	return Decode(buf[:n])
}

// endsHexLine reports whether b is 32 hex digits followed by a line end (nothing more is expected then).
func endsHexLine(b []byte) bool {
	t := bytes.TrimSpace(b)
	return len(t) == 32 && len(b) > len(t) && b[len(b)-1] == '\n' && isHex(t)
}

func isHex(b []byte) bool {
	for _, c := range b {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
			return false
		}
	}
	return true
}

// Decode takes 16 raw bytes or 32 hex digits.
func Decode(b []byte) (salt [16]byte, err error) {
	if len(b) == 16 {
		copy(salt[:], b)
		return salt, nil
	}
	t := bytes.TrimSpace(b)
	if len(t) == 32 && isHex(t) {
		if _, err := hex.Decode(salt[:], t); err == nil {
			return salt, nil
		}
	}
	return [16]byte{}, errors.New("the salt must be 16 raw bytes or 32 hex digits")
}

// Wipe clears a salt.
func Wipe(b *[16]byte) { *b = [16]byte{} }
