# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Start, status and stop of this node (task/interfaces/deploy.md)."""
from __future__ import annotations

import http.client
import json
import os
import signal
import sys
import time

from . import agent, files, processes, rundir, web

READY_SECONDS = 45.0         # for the runner to answer; start may take 50 s
STOP_SECONDS = 12.0          # for the supervisor to stop the runner and itself; stop may take 20 s


def status() -> dict:
    view = {"ready": False, "api_url": None, "runner_pid": None, "supervisor_pid": None,
            "node_id": os.environ["IDD_NODE_ID"], "role": os.environ["IDD_NODE_ROLE"]}
    for role in ("supervisor", "runner"):
        about = rundir.read(role)
        if processes.running(about.get("process")):
            view[role + "_pid"] = processes.pid_of(about["process"])
            view["api_url"] = about.get("api_url")
    if view["api_url"] is not None:
        try:
            with web.direct.open(view["api_url"] + "/readyz", timeout=3) as response:
                view["ready"] = json.load(response) == {"ok": True}
        except (OSError, ValueError, http.client.HTTPException):
            pass
    return view


def start() -> int:
    """Start the supervisor, which leaves at once if there is one, and wait until the runner answers."""
    files.make_dirs(files.data_dir() / "log")
    with open(files.data_dir() / "log" / "supervisor.log", "ab") as log:
        processes.spawn("-m", "trainplat.supervisor", stdout=log, stderr=log, start_new_session=True)
    deadline = time.monotonic() + READY_SECONDS
    while time.monotonic() < deadline:
        if status()["ready"]:
            return 0
        time.sleep(0.1)
    print("the runner did not become ready", file=sys.stderr)
    return 1


def stop() -> int:
    """End every process of the platform on this node, also when only some of them are left. The jobs stay as
    they are."""
    supervisor = rundir.read("supervisor").get("process")
    if processes.running(supervisor):
        try:
            os.kill(processes.pid_of(supervisor), signal.SIGTERM)      # it stops the runner, and an agent its rank
        except ProcessLookupError:
            pass
        processes.wait(supervisor, STOP_SECONDS)
    processes.end(supervisor)
    processes.end(rundir.read("runner").get("process"))
    processes.end(agent.recorded()["process"])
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
