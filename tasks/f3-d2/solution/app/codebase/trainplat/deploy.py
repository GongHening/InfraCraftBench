# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Start, status and stop of the deployment (task/interfaces/deploy.md)."""
from __future__ import annotations

import http.client
import json
import os
import signal
import sys
import time
from urllib.request import ProxyHandler, build_opener

from . import files, processes, rundir
from .store import Store

READY_SECONDS = 110.0


def status() -> dict:
    view = {"ready": False, "api_url": None, "runner_pid": None, "supervisor_pid": None}
    for role in ("supervisor", "runner"):
        about = rundir.read(role)
        if processes.running(about.get("process")):
            view[role + "_pid"] = processes.pid_of(about["process"])
            view["api_url"] = about.get("api_url")
    if view["api_url"] is not None:
        try:
            with build_opener(ProxyHandler({})).open(view["api_url"] + "/readyz", timeout=3) as response:
                view["ready"] = json.load(response) == {"ok": True}
        except (OSError, ValueError, http.client.HTTPException):
            pass
    return view


def start() -> int:
    """Start the supervisor, which leaves at once if there is one, and wait until the runner answers."""
    files.make_dirs(files.data_dir() / "log")
    with open(files.data_dir() / "log" / "supervisor.log", "ab") as log:
        processes.spawn("supervisor", stdout=log, stderr=log, start_new_session=True)
    deadline = time.monotonic() + READY_SECONDS
    while time.monotonic() < deadline:
        if status()["ready"]:
            return 0
        time.sleep(0.1)
    print("the runner did not become ready", file=sys.stderr)
    return 1


def stop() -> int:
    """End every process of the platform, also when only some of them are left. The jobs stay as they are."""
    supervisor = rundir.read("supervisor").get("process")
    if processes.running(supervisor):
        try:
            os.kill(processes.pid_of(supervisor), signal.SIGTERM)      # it stops the runner, which stops the worker
        except ProcessLookupError:
            pass
        processes.wait(supervisor, 40)
    processes.end(supervisor)
    processes.end(rundir.read("runner").get("process"))
    Store.create()                                       # there is none before the first start
    for job in Store().jobs():
        processes.end_attempt(job)
    rundir.withdraw("runner")
    rundir.withdraw("supervisor")
    return 0


def main() -> int:
    if sys.argv[1] == "start":
        return start()
    if sys.argv[1] == "stop":
        return stop()
    view = status()
    print(json.dumps(view))
    return 0 if view["ready"] else 1


if __name__ == "__main__":
    sys.exit(main())
