"""The controller daemon as the target of a signal: its identity and its native wait status."""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import time

from .multinode_observe import identity
from .multinode_probe import SubmissionFailure, deploy
from .multinode_queries import daemon_pid

# As long as a node may take to become ready. A controller that an earlier fault ended is waited for.
AUTHORITY_SECONDS = 50


def authoritative_pid(controller, seconds=AUTHORITY_SECONDS):
    """The host PID of the daemon that deploy.sh status names, once the controller is ready."""
    until = time.monotonic() + seconds
    while True:
        status = deploy(controller, "status", 5)
        try:
            if status["exit_code"] == 0:
                return daemon_pid(controller, json.loads(status["stdout"])["runner_pid"])
            reason = status["stderr"][-400:]
        except (KeyError, RuntimeError, TypeError, ValueError) as error:
            reason = str(error)
        if time.monotonic() > until:
            raise SubmissionFailure(f"the controller was not ready within {seconds} s: {reason}")
        time.sleep(.2)


def killed_line(trace, seconds=10):
    """The line in which strace recorded SIGKILL as the end of the traced process, or None."""
    until = time.monotonic() + seconds
    while True:
        lines = trace.read_text(errors="replace").splitlines() if trace.is_file() else []
        for line, text in enumerate(lines, start=1):
            if text.endswith("+++ killed by SIGKILL +++"):
                return line
        if time.monotonic() > until:
            return None
        time.sleep(.05)


class ControllerTrace:
    """strace on one controller daemon, from before the planned moment until the daemon has ended.

    The writes and flushes in the trace show what the daemon was doing when it ended."""

    def __init__(self, controller, path):
        self.controller, self.path = controller, Path(path)
        self.process = None

    def __enter__(self):
        try:
            self.path.mkdir()
            self.pid = authoritative_pid(self.controller)
            self.ticks = identity(self.pid)
            stem = self.path / f"pid-{self.pid}"
            self.main = stem.with_name(f"{stem.name}.{self.pid}")  # The trace of the thread group leader.
            with (self.path / "strace-stderr.txt").open("x") as stderr:
                self.process = subprocess.Popen(
                    ["strace", "-ff", "-q", "-ttt", "-yy", "-s", "0",
                     "-e", "trace=pwrite64,write,fsync,fdatasync", "-o", str(stem), "-p", str(self.pid)],
                    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=stderr)
            until = time.monotonic() + 5
            while self.process.poll() is None and time.monotonic() < until:
                status = Path(f"/proc/{self.pid}/status").read_text()
                if any(line.startswith("TracerPid:") and int(line.split()[-1]) for line in status.splitlines()):
                    return self
                time.sleep(.01)
            raise RuntimeError("could not attach the exit observer to the controller daemon")
        except BaseException:
            self.__exit__()
            raise

    def __exit__(self, *exc):
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            self.process.wait(timeout=10)
