#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deployment adapter. State is local to each provisioned controller/worker/I/O node."""
import argparse
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.environ.get("IDD_DATA_DIR", "/data"))
STATE = DATA / "deployment.json"


def identity():
    topology = json.loads(Path(os.environ["IDD_TOPOLOGY_FILE"]).read_text())
    node = next(n for n in topology["nodes"] if n["id"] == os.environ["IDD_NODE_ID"])
    return topology, node


def alive(pid):
    try:
        os.kill(pid, 0)
        return Path(f"/proc/{pid}/stat").read_text().split(") ", 1)[1][0] != "Z"
    except (ProcessLookupError, FileNotFoundError):
        return False


def status():
    topology, node = identity()
    saved = json.loads(STATE.read_text()) if STATE.exists() else {"pids": []}
    ready = bool(saved["pids"]) and all(alive(pid) for pid in saved["pids"])
    api = None if node["role"] == "io" else f'http://{node["address"]}:{node["api_port"]}'
    if ready:
        try:
            if api:
                with urllib.request.urlopen(api + "/readyz", timeout=2) as response:
                    ready = response.status == 200
            else:
                host, port = topology["io_address"].rsplit(":", 1)
                with socket.create_connection((host, int(port)), timeout=2):
                    pass
        except OSError:
            ready = False
    return {"ready": ready, "node_id": node["id"], "role": node["role"], "api_url": api,
            "runner_pid": saved["pids"][-1] if saved["pids"] else None, "pids": saved["pids"]}


def stop():
    if not STATE.exists():
        return
    for pid in json.loads(STATE.read_text())["pids"]:
        try:
            os.killpg(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    # Training gets its own process group. Ask the local worker to kill it before
    # worker teardown in a production implementation; v0 also records launch PID.
    STATE.unlink(missing_ok=True)


def start():
    if status()["ready"]:
        return
    stop()
    topology, node = identity()
    DATA.mkdir(parents=True, exist_ok=True)
    environment = {**os.environ, "IDTRAIN_IO_ADDRESS": topology["io_address"]}
    commands = []
    if node["role"] in ("io", "worker"):
        commands.append([str(ROOT / "bin/checkpoint-io"), "agent" if node["role"] == "worker" else "service"])
    if node["role"] != "io":
        commands.append([str(ROOT / "bin/train-manager")])
    pids = []
    for index, command in enumerate(commands):
        with (DATA / f"daemon-{index}.log").open("ab") as output:
            child = subprocess.Popen(command, env=environment, stdout=output, stderr=output, start_new_session=True)
        pids.append(child.pid)
    STATE.write_text(json.dumps({"pids": pids}))
    for _ in range(100):
        if status()["ready"]:
            return
        time.sleep(0.1)
    raise RuntimeError("node did not become ready")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["start", "status", "stop"])
    action = parser.parse_args().action
    if action == "start":
        start()
    elif action == "stop":
        stop()
    else:
        print(json.dumps(status()))
