#!/usr/bin/env python3
"""Deploy and stop one node, with PID/start-time ownership and I/O supervision."""
import argparse
import contextlib
import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import urllib.request

from juniper_store import atomic_json

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.environ.get("IDD_DATA_DIR", "/data"))
STATE = DATA / "deployment.json"
CHILD = DATA / "io-child.json"


def identity():
    topology = json.loads(Path(os.environ["IDD_TOPOLOGY_FILE"]).read_text())
    return topology, next(n for n in topology["nodes"] if n["id"] == os.environ["IDD_NODE_ID"])


def process(pid):
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        if fields[0] != "Z":
            return {"pid": pid, "start": int(fields[19])}
    except (OSError, ValueError):
        pass
    return None


def saved(path):
    try:
        record = json.loads(path.read_bytes())
        return record if process(record["pid"]) == record else None
    except (FileNotFoundError, KeyError, ValueError):
        return None


def status():
    topology, node = identity()
    leader = saved(STATE)
    child = saved(CHILD) if node["role"] == "io" and leader else None
    ready = bool(leader) and (node["role"] != "io" or bool(child))
    api = None if node["role"] == "io" else f'http://{node["address"]}:{node["api_port"]}'
    if ready:
        try:
            url = (api or "http://" + topology["io_address"]) + "/readyz"
            with urllib.request.urlopen(url, timeout=1) as response:
                ready = response.status == 200 and json.load(response) == {"ok": True}
        except (OSError, ValueError):
            ready = False
    pids = [r["pid"] for r in (leader, child) if r]
    return {"ready": ready, "node_id": node["id"], "role": node["role"], "api_url": api,
            "runner_pid": pids[-1] if pids else None, "pids": pids}


def supervise():
    running = True
    child = None
    def terminate(*_):
        nonlocal running
        running = False
        if child and child.poll() is None:
            child.terminate()
    signal.signal(signal.SIGTERM, terminate)
    signal.signal(signal.SIGINT, terminate)
    while running:
        child = subprocess.Popen([sys.executable, str(ROOT / "codebase/juniper_io.py")])
        record = process(child.pid)
        if record:
            atomic_json(CHILD, record)
        if not running:
            child.terminate()
        child.wait()
        CHILD.unlink(missing_ok=True)
        if running:
            time.sleep(.15)


def stop():
    _, node = identity()
    leader = saved(STATE)
    if leader and node["role"] == "worker":
        base = f'http://{node["address"]}:{node["api_port"]}'
        try:
            with urllib.request.urlopen(urllib.request.Request(base + "/worker/stop", data=b"{}"), timeout=3) as reply:
                reply.read()
        except OSError:
            pass
    if leader:
        for sig, duration in ((signal.SIGTERM, 2), (signal.SIGKILL, 2)):
            if process(leader["pid"]) != leader:
                break
            with contextlib.suppress(ProcessLookupError):
                os.killpg(leader["pid"], sig)
            end = time.monotonic() + duration
            while time.monotonic() < end and process(leader["pid"]) == leader:
                time.sleep(.02)
    STATE.unlink(missing_ok=True)
    CHILD.unlink(missing_ok=True)


def start():
    if status()["ready"]:
        return
    stop()
    topology, node = identity()
    environment = {**os.environ, "IDTRAIN_IO_ADDRESS": topology["io_address"]}
    command = ([sys.executable, str(Path(__file__).resolve()), "supervise"] if node["role"] == "io"
               else [str(ROOT / "bin/train-manager")])
    with (DATA / "daemon.log").open("ab") as output:
        child = subprocess.Popen(command, env=environment, stdin=subprocess.DEVNULL,
                                 stdout=output, stderr=output, start_new_session=True)
    record = process(child.pid)
    if not record:
        raise RuntimeError("daemon failed to start")
    atomic_json(STATE, record)
    for _ in range(100):
        if status()["ready"]:
            return
        if child.poll() is not None:
            break
        time.sleep(.1)
    stop()
    raise RuntimeError("node did not become ready")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["start", "status", "stop", "supervise"])
    action = parser.parse_args().action
    if action == "supervise":
        supervise()
    elif action == "status":
        print(json.dumps(status()))
    else:
        DATA.mkdir(parents=True, exist_ok=True)
        with (DATA / "deploy.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            {"start": start, "stop": stop}[action]()
