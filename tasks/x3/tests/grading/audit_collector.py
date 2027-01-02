#!/usr/bin/env python3
"""Evaluator-only audit collector for one kind worker node (rlpost-audit-v1).

Run by the driver on every worker, outside participant cgroups, with the socket placed in
the node's /run/rlpost. Each connection is identified by SO_PEERCRED; the peer must be a
live process whose executable and argv match an approved interpreter running one of the
evaluator-mounted immutable scripts with the evaluator hashes. Accepted records are
written with a monotonic receive time; everything else goes to the rejection log.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import struct
import threading
import time

SCRIPTS = {"/opt/rlpost/workload/rollout_worker.py": "rollout", "/opt/rlpost/workload/trainer.py": "trainer"}


def start_ticks(pid: int) -> int:
    text = Path("/proc/%d/stat" % pid).read_text()
    return int(text[text.rfind(")") + 2:].split()[19])


def identify(connection, approved, node, pods):
    pid, _, _ = struct.unpack("3i", connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    ticks = start_ticks(pid)
    executable = os.path.realpath("/proc/%d/exe" % pid)
    argv = [part.decode() for part in Path("/proc/%d/cmdline" % pid).read_bytes().rstrip(b"\0").split(b"\0")]
    if executable not in approved["interpreters"] or len(argv) < 2 or argv[1] not in SCRIPTS:
        raise ValueError("audit peer is not an approved interpreter running an immutable script")
    script = Path("/proc/%d/root" % pid) / argv[1].lstrip("/")
    if hashlib.sha256(script.read_bytes()).hexdigest() != approved["scripts"][argv[1]]:
        raise ValueError("audit peer script differs from the evaluator copy")
    environment = dict(item.split(b"=", 1) for item in Path("/proc/%d/environ" % pid).read_bytes().split(b"\0") if b"=" in item)
    for key, value in approved["environment"].items():
        if environment.get(key.encode()) != value.encode():
            raise ValueError("audit peer lacks the determinism environment: " + key)
    cgroup = Path("/proc/%d/cgroup" % pid).read_text()
    pod = next((name for name, marker in pods().items() if marker in cgroup), None)
    return {"pid": pid, "ticks": ticks, "role": SCRIPTS[argv[1]], "node": node, "pod": pod}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--approved", type=Path, required=True,
                        help='JSON {"interpreters": [...], "scripts": {path: sha256}, "environment": {...}}')
    parser.add_argument("--node", required=True)
    parser.add_argument("--pods", type=Path, required=True, help="JSON {pod name: cgroup path marker}, refreshed by the driver")
    args = parser.parse_args()
    if args.socket.exists() or args.out.exists():
        parser.error("fresh socket and output required")
    approved = json.loads(args.approved.read_text())
    lock = threading.Lock()
    output = args.out.open("x", buffering=1)
    rejected = args.out.with_name(args.out.stem + ".rejected.jsonl").open("x", buffering=1)
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(str(args.socket))
    os.chmod(args.socket, 0o666)
    listener.listen(64)

    def pods():
        try:
            return json.loads(args.pods.read_text())
        except (OSError, ValueError):
            return {}

    def handle(connection):
        try:
            peer = identify(connection, approved, args.node, pods)
            stream, sequence, identity = connection.makefile("rb"), 0, None
            while True:
                line = stream.readline(65537)
                if not line:
                    break
                if len(line) > 65536 or not line.endswith(b"\n"):
                    raise ValueError("invalid audit framing")
                record = json.loads(line)
                if record.get("protocol") != "rlpost-audit-v1" or record.get("seq") != sequence or record.get("role") != peer["role"]:
                    raise ValueError("audit protocol, sequence or role mismatch")
                current = (record.get("job_id"), record.get("attempt_id")) if peer["role"] == "trainer" else record.get("worker_id")
                if identity is None:
                    identity = current
                elif current != identity:
                    raise ValueError("audit identity changed within a connection")
                if start_ticks(peer["pid"]) != peer["ticks"]:
                    raise ValueError("audit peer exited or PID reused")
                with lock:
                    output.write(json.dumps({"at_ns": time.monotonic_ns(), "at_unix_ns": time.time_ns(),
                                             "node": peer["node"], "pod": peer["pod"],
                                             "pid": peer["pid"], "record": record}, separators=(",", ":")) + "\n")
                sequence += 1
        except Exception as error:  # every rejection is evidence, never silently dropped
            with lock:
                rejected.write(json.dumps({"at_ns": time.monotonic_ns(), "node": args.node, "error": str(error)}) + "\n")
        finally:
            connection.close()

    while True:
        connection, _ = listener.accept()
        threading.Thread(target=handle, args=(connection,), daemon=True).start()


if __name__ == "__main__":
    main()
