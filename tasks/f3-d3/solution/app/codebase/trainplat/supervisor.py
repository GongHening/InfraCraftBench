# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Keep exactly one runner alive on this node: start it, and start it again whenever it dies.

SIGTERM stops the runner and then the supervisor. The supervisor holds no job state at all.
"""
from __future__ import annotations

import signal
import subprocess
import sys
import time

from . import files, processes, rundir

PAUSE_SECONDS = 0.2
STOP_SECONDS = 8.0           # for the runner to end by itself


def main() -> int:
    if not rundir.take("supervisor", wait=False):
        return 0                                         # another one is at work
    stopping = []
    signal.signal(signal.SIGTERM, lambda *_: stopping.append(True))
    rundir.announce("supervisor")
    pause = PAUSE_SECONDS
    with open(files.data_dir() / "log" / "runner.log", "ab") as log:
        while not stopping:
            started = time.monotonic()
            runner = processes.spawn("platform/main.py", stdout=log, stderr=log)
            while runner.poll() is None and not stopping:
                time.sleep(0.05)
            if stopping:
                runner.terminate()
                try:
                    runner.wait(timeout=STOP_SECONDS)
                except subprocess.TimeoutExpired:
                    runner.kill()
                    runner.wait()
            else:                                        # one that dies at once is not started in a tight loop
                pause = min(2 * pause, 5.0) if time.monotonic() - started < 5 else PAUSE_SECONDS
                time.sleep(pause)
    return 0


if __name__ == "__main__":
    sys.exit(main())
