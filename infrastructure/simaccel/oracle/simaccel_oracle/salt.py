"""Reading the run salt from a file descriptor (--salt-fd N).

The salt is 128 bits, delivered as 16 raw bytes or as 32 hexadecimal digits (white space around them is ignored), the same
formats the daemon takes with its own --salt-fd, so that the grader can hand the same descriptor contents to both. It is
never read from the command line or the environment, it is held in mutable buffers only (never in a str, bytes or int
object of this module), and the buffers are overwritten as soon as they are no longer needed: `read_salt_fd` wipes its
read buffer before it returns, and the caller wipes the 16-byte result right after the device has been created.

Before it reads the salt the command line calls `protect_process`: no core file can be written for the process (RLIMIT_CORE 0)
and no other process of the same user can read its memory or trace it (PR_SET_DUMPABLE 0, which also stops the dump that a
piped core pattern hands to a program that may or may not honour the limit). A program that holds a run salt in a process of its own should call it too.

What this cannot do: Python and the kernel may hold other copies that no program can wipe (a pipe buffer in the kernel until
it is read, pages of a swapped-out process). A privileged process can still read the memory. The descriptor is closed after
reading.
"""
from __future__ import annotations

import ctypes
import os
import resource
import select
import time

from .errors import InstallationError, SaltError

SALT_BYTES = 16
PR_GET_DUMPABLE, PR_SET_DUMPABLE = 3, 4                  # <linux/prctl.h>
MAX_SALT_INPUT = 128                                     # more than this is not a salt
FIRST_BYTE_TIMEOUT_S = 30.0                              # nothing at all arrived: give up
IDLE_TIMEOUT_S = 2.0                                     # after the first byte: a writer that stays silent and holds the pipe open

_HEX = {c: v for v, c in enumerate(b"0123456789abcdef")}
_HEX.update({c: v for v, c in enumerate(b"0123456789ABCDEF")})
_WHITE = frozenset(b" \t\r\n\v\f")


def wipe(buf) -> None:
    """Overwrites a bytearray, a ctypes array or a memoryview of writable bytes with zeros (never a bytes object)."""
    if isinstance(buf, bytearray):
        for i in range(len(buf)):
            buf[i] = 0
        return
    if isinstance(buf, memoryview):
        buf[:] = bytes(len(buf))
        return
    ctypes.memset(ctypes.addressof(buf), 0, ctypes.sizeof(buf))


def _limit_core_dumps() -> None:
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))     # soft and hard: the process cannot raise it again


def _make_undumpable() -> None:
    libc = ctypes.CDLL(None, use_errno=True)
    libc.prctl.argtypes = [ctypes.c_int, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong]
    libc.prctl.restype = ctypes.c_int
    if libc.prctl(PR_SET_DUMPABLE, 0, 0, 0, 0) != 0:
        e = ctypes.get_errno()
        raise OSError(e, os.strerror(e))
    if libc.prctl(PR_GET_DUMPABLE, 0, 0, 0, 0) != 0:     # the flag must read back as 0
        raise OSError("the process is still dumpable")


def protect_process() -> None:
    """Keeps the secrets of this process out of core files and away from other processes of the same user: RLIMIT_CORE 0,
    and the dumpable flag cleared (then no core dump of any kind, no ptrace and no read of /proc/PID/mem by a process that has
    no privilege over this one). Fails closed: if either cannot be done the salt must not be read (installation error)."""
    try:
        _limit_core_dumps()
        _make_undumpable()
    except (OSError, ValueError, AttributeError) as e:
        raise InstallationError(f"cannot protect the run salt in this process: {e}") from None


def decode_salt(data: bytearray, n: int) -> bytearray:
    """data[:n] as a salt: 16 raw bytes, or 32 hex digits with white space around them. Returns a new 16-byte bytearray."""
    if n == SALT_BYTES:
        out = bytearray(SALT_BYTES)                      # filled byte by byte: no slice or copy that could be left unwiped
        for i in range(SALT_BYTES):
            out[i] = data[i]
        return out
    lo, hi = 0, n
    while lo < hi and data[lo] in _WHITE:
        lo += 1
    while hi > lo and data[hi - 1] in _WHITE:
        hi -= 1
    if hi - lo == 2 * SALT_BYTES and all(data[i] in _HEX for i in range(lo, hi)):
        out = bytearray(SALT_BYTES)
        for i in range(SALT_BYTES):
            out[i] = (_HEX[data[lo + 2 * i]] << 4) | _HEX[data[lo + 2 * i + 1]]
        return out
    if n < SALT_BYTES:
        raise SaltError(f"the salt is too short: {n} bytes arrived, 16 raw bytes or 32 hex digits are needed")
    raise SaltError(f"the salt must be 16 raw bytes or 32 hex digits ({n} bytes arrived)")


def _ends_hex_line(data: bytearray, n: int) -> bool:
    """32 hex digits and a line end: nothing more is expected."""
    if n < 2 * SALT_BYTES + 1 or data[n - 1] != 0x0A:
        return False
    hi = n
    while hi > 0 and data[hi - 1] in _WHITE:
        hi -= 1
    lo = 0
    while lo < hi and data[lo] in _WHITE:
        lo += 1
    return hi - lo == 2 * SALT_BYTES and all(data[i] in _HEX for i in range(lo, hi))


def read_salt_fd(fd: int) -> bytearray:
    """Reads the salt from descriptor fd, closes it and returns the 16 salt bytes in a new bytearray, which the caller must
    wipe. Reads until end of file; a pipe whose writer stays open is also served: the read ends after 32 hex digits and a
    line end, or after two seconds without a byte once something has arrived (the daemon's rule). Raises SaltError."""
    if not isinstance(fd, int) or isinstance(fd, bool) or fd < 0 or fd > 0x7FFFFFFF:
        raise SaltError("the salt descriptor must be a non-negative integer")
    try:
        os.fstat(fd)
    except OSError:
        raise SaltError(f"--salt-fd {fd} is not an open file descriptor") from None
    buf = bytearray(MAX_SALT_INPUT + 1)
    view = memoryview(buf)
    n = 0
    deadline = time.monotonic() + FIRST_BYTE_TIMEOUT_S
    try:
        poller = select.poll()
        try:
            poller.register(fd, select.POLLIN)
        except (OSError, ValueError):
            raise SaltError(f"--salt-fd {fd} cannot be read") from None
        while n < len(buf):
            timeout = (IDLE_TIMEOUT_S if n else max(0.0, deadline - time.monotonic())) * 1000.0
            try:
                events = poller.poll(timeout)
            except InterruptedError:
                continue
            if not events:
                if n == 0:
                    raise SaltError(f"nothing arrived on --salt-fd {fd}")
                break
            try:
                m = os.readv(fd, [view[n:]])
            except InterruptedError:
                continue
            except BlockingIOError:
                continue
            except OSError:
                raise SaltError(f"--salt-fd {fd} cannot be read") from None
            if m == 0:
                break
            n += m
            if _ends_hex_line(buf, n):
                break
        if n > MAX_SALT_INPUT:
            raise SaltError("the salt input is longer than a salt can be")
        return decode_salt(buf, n)
    finally:
        view.release()
        wipe(buf)
        try:
            os.close(fd)
        except OSError:
            pass
