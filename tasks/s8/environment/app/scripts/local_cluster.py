#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Development convenience: run all 20 Lattice processes on loopback."""
import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PARAMS = {"lease_ms": 10000, "lease_grace_ms": 5000, "chunk_size": 4194304, "replication": 3, "shards": 4,
          "deadline_ms": 10000}


def free_ports(count):
    sockets, ports = [], []
    for _ in range(count):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        sockets.append(s)
        ports.append(s.getsockname()[1])
    for s in sockets:
        s.close()
    return ports


def make_inventory(state):
    ports = iter(free_ports(40))
    procs = []
    for shard in range(4):
        for replica in range(3):
            procs.append({"id": f"kv-{shard}-{replica}", "role": "kv", "host": "127.0.0.1", "port": next(ports),
                          "http_port": next(ports), "data_dir": str(state / "kv" / f"{shard}-{replica}"),
                          "shard": shard, "replica": replica})
    for n in range(1, 4):
        procs.append({"id": f"meta-{n}", "role": "meta", "host": "127.0.0.1", "port": next(ports),
                      "http_port": next(ports), "data_dir": str(state / "meta" / str(n))})
    for n in range(1, 5):
        procs.append({"id": f"chunk-{n}", "role": "chunk", "host": "127.0.0.1", "port": next(ports),
                      "http_port": next(ports), "volume": str(state / "volumes" / f"chunk-{n}")})
    procs.append({"id": "gc-1", "role": "gc", "host": "127.0.0.1", "http_port": next(ports),
                  "data_dir": str(state / "gc")})
    return {"schema": "lattice-inventory-v1", "cluster_id": "local-dev", "params": dict(PARAMS), "processes": procs}


def ready(proc):
    try:
        with urllib.request.urlopen(f"http://{proc['host']}:{proc['http_port']}/healthz", timeout=1) as response:
            return response.status == 200 and json.load(response).get("ready") is True
    except (OSError, ValueError):
        return False


def start(state):
    state.mkdir(parents=True, exist_ok=True)
    (state / "logs").mkdir(exist_ok=True)
    inventory = make_inventory(state)
    inventory_path = state / "inventory.json"
    inventory_path.write_text(json.dumps(inventory, indent=2) + "\n")
    pids = {}
    for proc in inventory["processes"]:
        log = open(state / "logs" / f"{proc['id']}.log", "ab")
        child = subprocess.Popen(["bash", str(ROOT / "deploy.sh"), "--inventory", str(inventory_path), "--process", proc["id"]],
                                 stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        pids[proc["id"]] = child.pid
    (state / "pids.json").write_text(json.dumps(pids, indent=2) + "\n")
    deadline = time.monotonic() + 30
    waiting = list(inventory["processes"])
    while waiting and time.monotonic() < deadline:
        waiting = [p for p in waiting if not ready(p)]
        time.sleep(0.2)
    if waiting:
        print("local_cluster: not ready: " + ", ".join(p["id"] for p in waiting), file=sys.stderr)
        stop(state)
        return 1
    print(inventory_path)
    return 0


def stop(state):
    pids_file = state / "pids.json"
    if not pids_file.exists():
        return 0
    pids = json.loads(pids_file.read_text())
    for pid in pids.values():
        try:
            os.killpg(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    deadline = time.monotonic() + 10
    for pid in pids.values():
        while time.monotonic() < deadline:
            try:
                os.killpg(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.1)
        try:
            os.killpg(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    pids_file.unlink()
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["start", "stop"])
    parser.add_argument("--state-dir", required=True, type=Path)
    args = parser.parse_args()
    state = args.state_dir.resolve()
    return start(state) if args.action == "start" else stop(state)


if __name__ == "__main__":
    sys.exit(main())
