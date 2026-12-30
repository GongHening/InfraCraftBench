#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Starts and stops Wren services over the evaluator-provided SSH access.

The built tree is mounted at inventory.app_root on every node, so nothing is
copied; services are started with nohup and tracked by pid files in their node's
state directory.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from functools import partial
import json
from pathlib import Path
import shlex
import subprocess
import sys
import time
import urllib.error
import urllib.request

COORD_PORT, WORKER_PORT = 7400, 7410


def ssh(node: dict, command: str, timeout: float = 60.0, check: bool = True) -> subprocess.CompletedProcess:
    result = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", node["ssh"], command],
                            capture_output=True, text=True, timeout=timeout)
    if check and result.returncode != 0:
        raise RuntimeError(f"{node['id']}: {command!r} failed: {result.stderr.strip()}")
    return result


def http_ok(url: str) -> bool:
    try:
        with urllib.request.urlopen(url, timeout=2.0) as response:
            return response.status == 200
    except (urllib.error.URLError, OSError):
        return False


def stop_service(node: dict, name: str, grace: int = 10) -> None:
    pidfile = shlex.quote(f"{node['state_dir']}/{name}.pid")
    script = (f"if [ -f {pidfile} ]; then pid=$(cat {pidfile}); kill -TERM $pid 2>/dev/null; "
              f"for i in $(seq {grace * 10}); do kill -0 $pid 2>/dev/null || break; sleep 0.1; done; "
              f"kill -KILL $pid 2>/dev/null; rm -f {pidfile}; fi; true")
    ssh(node, script)


def start_service(node: dict, name: str, argv: list[str]) -> None:
    state = node["state_dir"]
    command = " ".join(shlex.quote(a) for a in argv)
    # Create the directory synchronously and record the actual service's PID.
    script = (f"mkdir -p {shlex.quote(state)} || exit 1; "
              f"nohup {command} >>{shlex.quote(state + '/' + name + '.log')} 2>&1 </dev/null & "
              f"echo $! >{shlex.quote(state + '/' + name + '.pid')}")
    ssh(node, script)


def in_parallel(*steps) -> None:
    """Runs the steps on all nodes at once and raises the first error after the last one has ended."""
    with ThreadPoolExecutor(len(steps)) as pool:
        for step in [pool.submit(step) for step in steps]:
            step.result()


def coordinator_url(inv: dict) -> str:
    return f"http://{inv['coordinator']['host']}:{COORD_PORT}"


def data_node(inv: dict, node_id: str) -> dict:
    for node in inv["data_nodes"]:
        if node["id"] == node_id:
            return node
    raise SystemExit(f"unknown data node {node_id}")


def start_coord(inv: dict) -> None:
    node = inv["coordinator"]
    stop_service(node, "coord")
    start_service(node, "coord", [f"{inv['app_root']}/build/bin/wren-coord", "serve",
                                  "--listen", f"0.0.0.0:{COORD_PORT}", "--dataset", inv["dataset"],
                                  "--state-dir", node["state_dir"],
                                  "--workers", ",".join(n["id"] for n in inv["data_nodes"])])


def start_worker(inv: dict, node_id: str, threads: int = 4, dataset: str | None = None) -> None:
    node = data_node(inv, node_id)
    stop_service(node, "worker")
    start_service(node, "worker", [f"{inv['app_root']}/build/bin/wren-worker",
                                   "--listen", f"0.0.0.0:{WORKER_PORT}",
                                   "--advertise", f"http://{node['host']}:{WORKER_PORT}",
                                   "--node-id", node["id"], "--dataset", dataset or inv["dataset"],
                                   "--coordinator", coordinator_url(inv),
                                   "--state-dir", node["state_dir"], "--threads", str(threads)])


def wait_ready(inv: dict, deadline: float) -> None:
    waiting = [coordinator_url(inv) + "/readyz"]
    waiting += [f"http://{n['host']}:{WORKER_PORT}/readyz" for n in inv["data_nodes"]]
    while waiting := [url for url in waiting if not http_ok(url)]:
        if time.monotonic() >= deadline:
            raise SystemExit("deployment did not become ready in time: " + ", ".join(waiting))
        time.sleep(0.2)


def status(inv: dict) -> dict:
    def pid(node: dict, name: str):
        out = ssh(node, f"cat {shlex.quote(node['state_dir'] + '/' + name + '.pid')} 2>/dev/null; true").stdout.strip()
        return int(out) if out.isdigit() else None
    return {"coordinator": {"pid": pid(inv["coordinator"], "coord")},
            "workers": {n["id"]: {"pid": pid(n, "worker")} for n in inv["data_nodes"]}}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["up", "down", "start-worker", "stop-worker", "start-coord", "status"])
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--node")
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--dataset")
    args = parser.parse_args()
    inv = json.loads(args.inventory.read_text())
    if inv.get("format") != "s20-inventory-v1":
        raise SystemExit("unsupported inventory format")
    if args.command == "up":
        if args.out is None:
            raise SystemExit("up requires --out")
        started = time.monotonic()
        # A worker that comes up before the coordinator registers as soon as that answers.
        in_parallel(partial(start_coord, inv), *(partial(start_worker, inv, n["id"]) for n in inv["data_nodes"]))
        wait_ready(inv, started + 180)
        endpoints = {"format": "s20-endpoints-v1", "coordinator": coordinator_url(inv),
                     "workers": {n["id"]: f"http://{n['host']}:{WORKER_PORT}" for n in inv["data_nodes"]}}
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(endpoints, indent=2) + "\n")
    elif args.command == "down":
        in_parallel(partial(stop_service, inv["coordinator"], "coord"),
                    *(partial(stop_service, node, "worker") for node in inv["data_nodes"]))
    elif args.command == "start-worker":
        start_worker(inv, args.node or "", args.threads, args.dataset)
    elif args.command == "stop-worker":
        stop_service(data_node(inv, args.node or ""), "worker")
    elif args.command == "start-coord":
        start_coord(inv)
    else:
        print(json.dumps(status(inv), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
