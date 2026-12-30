#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Per-node lifecycle for Osprey: start | stop | status.

Role and identity come from OSPREY_ROLE (controller|worker) and OSPREY_NODE_ID. A worker runs the node agent under a
supervisor, which replaces it when it dies. Processes are recognized by their command line. Unlike a pid file it cannot
name a process that is gone, and it also shows what a dead daemon left behind.
"""
from contextlib import contextmanager, suppress
import fcntl
import http.client
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
DATA = Path(os.environ.get("OSPREY_DATA_DIR", "/data/osprey"))
INVENTORY = Path(os.environ.get("OSPREY_INVENTORY", "/etc/osprey/inventory.json"))
CKPT_ROOT = os.environ.get("OSPREY_CKPT_ROOT", "/shared/osprey/ckpt")

AGENT = str(ROOT / "bin/osprey-agent")
SUPERVISOR = [sys.executable, "-B", str(ROOT / "codebase/deploy/node.py"), "supervise"]
CONTROLLER = [sys.executable, "-B", "-m", "coordinator"]
RANK = ["/opt/osprey/workload/train.py", "--job"]
# The last daemon of a role answers on the port of the node.
DAEMONS = {"controller": ("controller",), "worker": ("supervisor", "agent")}
PATIENCE = 50       # seconds. Every command has 120, and stop can need this twice.


def role():
    value = os.environ.get("OSPREY_ROLE")
    if value not in DAEMONS:
        raise SystemExit("set OSPREY_ROLE=controller|worker")
    return value


def node_id():
    value = os.environ.get("OSPREY_NODE_ID")
    if not value:
        raise SystemExit("set OSPREY_NODE_ID")
    return value


def arguments(pid):
    """The command line of a process. A main thread that has ended lost it, but not the threads that it left."""
    with suppress(OSError):
        for thread in os.listdir(f"/proc/{pid}/task"):
            with suppress(OSError):
                if raw := Path(f"/proc/{pid}/task/{thread}/cmdline").read_bytes():
                    return raw.decode(errors="replace").split("\0")[:-1]
    return []


def exists(pid):
    """Whether any thread of a process is left. Afterwards it only waits for its parent to take note."""
    try:
        state = Path(f"/proc/{pid}/stat").read_text().rpartition(") ")[2]
        return state[0] != "Z" or len(os.listdir(f"/proc/{pid}/task")) > 1
    except OSError:
        return False


def platform_processes():
    """The PIDs on this node by what they are."""
    found = {"supervisor": [], "agent": [], "controller": [], "rank": []}
    for pid in filter(str.isdecimal, os.listdir("/proc")):
        command = arguments(pid)
        for name, matches in (("supervisor", command[1:] == SUPERVISOR[1:]), ("agent", command[:1] == [AGENT]),
                              ("controller", command[1:] == CONTROLLER[1:]), ("rank", command[1:3] == RANK)):
            if matches:
                found[name].append(int(pid))
    return found


def serving_pid():
    """The PID in the answer of the daemon that serves the port of this node, None without an answer."""
    inventory = json.loads(INVENTORY.read_bytes())
    if role() == "controller":
        port, path = inventory["controller"]["api_port"], "/readyz"
    else:
        port, path = next(w["agent_port"] for w in inventory["workers"] if w["id"] == node_id()), "/healthz"
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        connection.request("GET", path)
        return json.load(connection.getresponse()).get("pid")
    except (OSError, http.client.HTTPException, ValueError):
        return None
    finally:
        connection.close()


def observe():
    """The status object of deploy.md."""
    found, serving = platform_processes(), serving_pid()
    daemons = DAEMONS[role()]
    alive = serving in found[daemons[-1]]
    return {"node_id": node_id(), "role": role(), "ready": alive and all(found[name] for name in daemons),
            "pids": sorted(pid for name in daemons for pid in found[name]),
            "writer_pid": None,         # every rank writes its own shard
            "agent_pid": serving if alive and role() == "worker" else None}


@contextmanager
def exclusive():
    """One start or stop at a time."""
    (DATA / "logs").mkdir(parents=True, exist_ok=True)
    with (DATA / "lifecycle.lock").open("w") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        yield


def launch(command, name):
    with (DATA / "logs" / f"{name}.log").open("ab") as log:
        subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True,
                         cwd=ROOT / "codebase")


def end(pids):
    """Kill processes and wait for their last threads. One that waits for the volume cannot be interrupted."""
    for pid in pids:
        with suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)
    deadline = time.monotonic() + PATIENCE
    while any(map(exists, pids)) and time.monotonic() < deadline:
        time.sleep(0.01)


def start():
    with exclusive():
        found = platform_processes()
        if role() == "controller":
            if not found["controller"]:
                launch(CONTROLLER, "controller")
        elif not found["supervisor"]:
            end(found["agent"])         # nobody would replace it any more
            launch(SUPERVISOR, "agent")
        deadline = time.monotonic() + PATIENCE
        while not observe()["ready"] and time.monotonic() < deadline:
            time.sleep(0.02)
    return status()


def stop():
    """Every part of the platform has to survive a crash, so there is nothing to gain from a gentle signal."""
    with exclusive():
        deadline = time.monotonic() + PATIENCE
        # Whatever a process started just before its end is found by the next look.
        while victims := [pid for pids in platform_processes().values() for pid in pids]:
            if time.monotonic() > deadline:
                print(f"processes {victims} do not end", file=sys.stderr)
                return 1
            end(victims)
    print(json.dumps({"node_id": node_id(), "stopped": True}))
    return 0


def status():
    observed = observe()
    print(json.dumps(observed))
    return 0 if observed["ready"] else 1


def supervise():
    """Run the agent and replace it whenever it ends."""
    command = [AGENT, "-node-id", node_id(), "-inventory", str(INVENTORY), "-ckpt-root", CKPT_ROOT,
               "-app-root", str(ROOT), "-data-dir", str(DATA)]
    while True:
        started = time.monotonic()
        code = subprocess.call(command)
        print(f"the agent ended with status {code}", flush=True)
        if time.monotonic() - started < 1:
            time.sleep(0.5)             # it does not even start, so do not spin


if __name__ == "__main__":
    actions = {"start": start, "stop": stop, "status": status, "supervise": supervise}
    if len(sys.argv) != 2 or sys.argv[1] not in actions:
        raise SystemExit("usage: node.py start|stop|status")
    sys.exit(actions[sys.argv[1]]())
