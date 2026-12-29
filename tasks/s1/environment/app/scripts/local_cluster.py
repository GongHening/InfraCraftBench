#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Unprivileged smoke topology; it makes NO dm-delay or resource-isolation claim."""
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


def stop(state):
    file = state / "processes.json"
    if not file.exists():
        return
    for process in json.loads(file.read_text()):
        pid = process["pid"]
        try:
            command = Path(f"/proc/{pid}/cmdline").read_bytes()
            if str(ROOT / "bin/harborstone").encode() in command and str(state / "inventory.json").encode() in command:
                os.killpg(pid, signal.SIGTERM)
        except (FileNotFoundError, ProcessLookupError):
            pass


def start(state):
    state.mkdir(parents=True, exist_ok=True)
    if (state / "processes.json").exists():
        raise SystemExit("state directory already owns a deployment; use a fresh directory")
    sockets = []
    nodes = []
    for role, count in (("control", 3), ("data", 5), ("gateway", 1)):
        for index in range(count):
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            sockets.append(sock)
            name = {"control": "c", "data": "d", "gateway": "g"}[role] + str(index + 1)
            nodes.append({"id": name, "role": role, "url": f"http://127.0.0.1:{sock.getsockname()[1]}",
                          "data_dir": str(state / "data" / name), "device": "local-smoke-no-dm"})
    inventory = state / "inventory.json"
    inventory.write_text(json.dumps({"cluster_id": "s1-smoke", "nodes": nodes, "alert_url": ""}, indent=2) + "\n")
    for sock in sockets:
        sock.close()
    processes = []
    try:
        for node in nodes:
            with (state / (node["id"] + ".log")).open("wb") as log:
                process = subprocess.Popen([str(ROOT / "bin/harborstone"), "--config", str(inventory), "--node", node["id"]],
                                           stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True)
            processes.append({"id": node["id"], "pid": process.pid})
            (state / "processes.json").write_text(json.dumps(processes))
        deadline = time.monotonic() + 30
        pending = list(nodes)
        while pending and time.monotonic() < deadline:
            ready = []
            for node in pending:
                try:
                    with urllib.request.urlopen(node["url"] + "/healthz", timeout=0.2) as response:
                        if response.status == 200 and json.load(response).get("ready") is True:
                            ready.append(node)
                except (OSError, ValueError):
                    pass
            pending = [n for n in pending if n not in ready]
            if pending:
                time.sleep(0.1)
        if pending:
            raise RuntimeError("not ready: " + ",".join(n["id"] for n in pending))
        endpoints = {"gateway": next(n["url"] for n in nodes if n["role"] == "gateway"),
                     "controls": [n["url"] for n in nodes if n["role"] == "control"],
                     "data": {n["id"]: n["url"] for n in nodes if n["role"] == "data"}}
        (state / "endpoints.json").write_text(json.dumps(endpoints, indent=2) + "\n")
        print(state / "endpoints.json")
    except BaseException:
        stop(state)
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("start", "stop"))
    parser.add_argument("--state-dir", type=Path, required=True)
    args = parser.parse_args()
    {"start": start, "stop": stop}[args.action](args.state_dir.resolve())
