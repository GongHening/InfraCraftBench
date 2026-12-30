# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Start, recognise and end the processes of the platform.

A pid is given to another process sooner or later, and after a reboot at once. Processes are
therefore recorded under a name made of boot, pid and start time, which never fits a second one.
"""
from __future__ import annotations

import os
from pathlib import Path
import signal
import subprocess
import sys
import time

CODEBASE = Path(__file__).resolve().parent.parent
PUMP_SECONDS = 10.0        # for a log pump to store what an ended worker had printed


def spawn(module: str, *arguments: str, **options) -> subprocess.Popen:
    """Run a module of this package in a process of its own."""
    return subprocess.Popen([sys.executable, "-B", "-m", "trainplat." + module, *arguments], cwd=CODEBASE,
                            stdin=subprocess.DEVNULL, **options)


def name_of(pid: int) -> str | None:
    """The name of a running process, or None if it has ended."""
    try:
        text = Path(f"/proc/{pid}/stat").read_text()
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    except OSError:
        return None
    fields = text[text.rfind(")") + 2:].split()
    state, threads, started = fields[0], int(fields[17]), fields[19]
    # The first thread can be a zombie while another one is still in a system call that writes.
    if state in ("Z", "X") and threads <= 1:
        return None
    return f"{boot}/{pid}/{started}"


def pid_of(name: str) -> int:
    return int(name.split("/")[1])


def running(name: str | None) -> bool:
    return name is not None and name_of(pid_of(name)) == name


def wait(name: str | None, seconds: float) -> bool:
    """Whether a process ends by itself within the given time."""
    deadline = time.monotonic() + seconds
    while running(name):
        if time.monotonic() > deadline:
            return False
        time.sleep(0.02)
    return True


def end(name: str | None) -> None:
    """SIGKILL a process and return once it has ended. Raises TimeoutError if it has not: then nothing may
    be done that relies on it."""
    if running(name):
        try:
            os.kill(pid_of(name), signal.SIGKILL)
        except ProcessLookupError:
            pass
        if not wait(name, 20.0):
            raise TimeoutError(f"process {pid_of(name)} does not end")


def end_attempt(job) -> None:
    """End what is on record for a job: the worker at once, its log pump when the output has been stored."""
    end(job["worker"])
    wait(job["pump"], PUMP_SECONDS)
    end(job["pump"])
