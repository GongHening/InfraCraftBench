#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Development cluster on 127.0.0.1: 2 metadata members, 1 witness, 12 chunk servers.

It isolates nothing and makes no performance or fault-injection claim.
"""
import argparse
import fcntl
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
RACKS = ("r1", "r2", "r3")


def available_ports():
    # Keep local listeners outside the Linux automatic client-port interval.
    # A deployment holds the allocation lock until the listeners are bound.
    low, high = map(int, Path("/proc/sys/net/ipv4/ip_local_port_range").read_text().split())
    for port in range(12000, 32768):
        if low <= port <= high:
            continue
        with socket.socket() as sock:
            try:
                sock.bind(("127.0.0.1", port))
            except OSError:
                continue
        yield port


def build_inventory(state, overrides):
    ports = available_ports()
    nodes = [
        {"id": "meta-a", "role": "meta", "rack": "r1", "features": {"ec_migrate": False}},
        {"id": "meta-b", "role": "meta", "rack": "r2", "features": {"ec_migrate": False}},
        {"id": "w1", "role": "witness", "rack": "r3"},
    ]
    for i in range(1, 13):
        nodes.append({"id": f"c{i:02d}", "role": "chunk", "rack": RACKS[(i - 1) // 4]})
    for node in nodes:
        node["url"] = f"http://127.0.0.1:{next(ports)}"
        if node["role"] == "chunk":
            node["peer_url"] = f"http://127.0.0.1:{next(ports)}"
        node["data_dir"] = str(state / "nodes" / node["id"] / "data")
        Path(node["data_dir"]).mkdir(parents=True, exist_ok=True)
        if node["id"] in overrides.get("node_features", {}):
            node["features"] = overrides["node_features"][node["id"]]
    config = {"cold_after_s": 604800, "scrub_period_s": 86400}
    config.update(overrides.get("config", {}))
    return {"schema": "tidewater-inventory-v1", "cluster_id": "tw-local", "alert_url": overrides.get("alert_url", ""),
            "config": config, "nodes": nodes}


def command(node, inventory):
    binary = "tidechunk" if node["role"] == "chunk" else "tidemeta"
    return [str(ROOT / "bin" / binary), "--inventory", str(inventory), "--node", node["id"]]


def launch(state, node):
    log = open(state / "logs" / f"{node['id']}.log", "ab")
    process = subprocess.Popen(command(node, state / "inventory.json"), stdin=subprocess.DEVNULL, stdout=log,
                               stderr=log, start_new_session=True)
    log.close()
    return process.pid


def ready(node):
    try:
        with urllib.request.urlopen(node["url"] + "/healthz", timeout=1) as response:
            return json.load(response).get("ready") is True
    except (OSError, ValueError):
        return False


def wait_ready(nodes, deadline):
    pending = list(nodes)
    while pending and time.monotonic() < deadline:
        pending = [n for n in pending if not ready(n)]
        if pending:
            time.sleep(0.25)
    return [n["id"] for n in pending]


def kill_group(pid, sig):
    try:
        os.killpg(pid, sig)
    except (ProcessLookupError, PermissionError):
        pass


def alive(pid):
    try:
        os.killpg(pid, 0)
        return True
    except (ProcessLookupError, PermissionError):
        return False


def stop_groups(pids):
    for pid in pids:
        kill_group(pid, signal.SIGTERM)
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and any(alive(p) for p in pids):
        time.sleep(0.1)
    for pid in pids:
        kill_group(pid, signal.SIGKILL)


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def start(state, overrides):
    lock_path = Path("/tmp") / f"tidewater-local-ports-{os.getuid()}.lock"
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return start_locked(state, overrides)


def start_locked(state, overrides):
    if (state / "pids.json").exists():
        sys.exit("state directory already holds a deployment")
    (state / "logs").mkdir(parents=True, exist_ok=True)
    inventory = build_inventory(state, overrides)
    save(state / "inventory.json", inventory)
    pids = {}
    order = sorted(inventory["nodes"], key=lambda n: {"witness": 0, "meta": 1, "chunk": 2}[n["role"]])
    for node in order:
        pids[node["id"]] = launch(state, node)
        save(state / "pids.json", pids)
    missing = wait_ready(inventory["nodes"], time.monotonic() + 60)
    endpoints = {"cluster_id": inventory["cluster_id"], "alert_url": inventory["alert_url"],
                 "meta": [n["url"] for n in inventory["nodes"] if n["role"] == "meta"],
                 "witness": next(n["url"] for n in inventory["nodes"] if n["role"] == "witness"),
                 "chunk": {n["id"]: {"url": n["url"], "peer_url": n["peer_url"], "rack": n["rack"], "data_dir": n["data_dir"]}
                           for n in inventory["nodes"] if n["role"] == "chunk"}}
    save(state / "endpoints.json", endpoints)
    if missing:
        print("not ready: " + ", ".join(missing), file=sys.stderr)
        return 1
    return 0


def restart(state, node_id):
    inventory = json.loads((state / "inventory.json").read_text())
    pids = json.loads((state / "pids.json").read_text())
    node = next((n for n in inventory["nodes"] if n["id"] == node_id), None)
    if node is None:
        sys.exit(f"unknown node {node_id}")
    if node_id in pids:
        stop_groups([pids[node_id]])
    pids[node_id] = launch(state, node)
    save(state / "pids.json", pids)
    return 1 if wait_ready([node], time.monotonic() + 60) else 0


def stop(state):
    path = state / "pids.json"
    if path.exists():
        stop_groups(list(json.loads(path.read_text()).values()))
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--overrides", type=Path)
    parser.add_argument("--restart")
    parser.add_argument("--stop", action="store_true")
    args = parser.parse_args()
    state = args.state_dir.resolve()
    if args.stop:
        return stop(state)
    if args.restart:
        return restart(state, args.restart)
    overrides = json.loads(args.overrides.read_text()) if args.overrides else {}
    return start(state, overrides)


if __name__ == "__main__":
    sys.exit(main())
