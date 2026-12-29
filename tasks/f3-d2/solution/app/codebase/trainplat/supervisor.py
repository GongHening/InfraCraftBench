# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Keep exactly one runner alive: start it, and start it again whenever it dies.

SIGTERM stops the runner and then the supervisor. The supervisor holds no job state at all.
"""
from __future__ import annotations

import os
from pathlib import Path
import signal
import subprocess
import sys
import time

CODEBASE = Path(__file__).resolve().parent.parent
RUN_DIR = Path(os.environ.get("IDD_DATA_DIR", "/data")) / "run"


def main() -> int:
    RUN_DIR.mkdir(parents=True, exist_ok=True)
    (RUN_DIR / "supervisor.pid").write_text(str(os.getpid()))
    state = {"stop": False, "child": None}

    def stop(*_):
        state["stop"] = True
        child = state["child"]
        if child is not None and child.poll() is None:
            child.terminate()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    log = open(RUN_DIR / "runner.log", "ab")
    while not state["stop"]:
        child = subprocess.Popen([sys.executable, "-B", "-m", "trainplat.runner"], cwd=str(CODEBASE),
                                 stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                 env={**os.environ, "PYTHONPATH": str(CODEBASE)})
        state["child"] = child
        (RUN_DIR / "runner.pid").write_text(str(child.pid))
        child.wait()
        if not state["stop"]:
            time.sleep(0.2)
    for name in ("supervisor.pid", "runner.pid", "endpoints.json"):
        try:
            (RUN_DIR / name).unlink()
        except FileNotFoundError:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
