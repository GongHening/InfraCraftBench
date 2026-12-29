#!/usr/bin/env python3
"""Evaluator-only heron-audit-v1 collector with Linux peer identity validation.

The driver runs one collector per worker node, bound to /run/heron/audit.sock in
the node's mount namespace, and keeps the registry and outputs outside every
participant-visible path. A connection is accepted only from a process that the
driver registered at exec time (PID, start time, executable, argv and HERON_*
launch identity). Every accepted record is timestamped on the evaluator clock;
rejections are written to a separate stream and become tamper evidence.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import socket
import struct
import threading
import time


def process_start_ticks(pid: int) -> int:
    text = Path(f"/proc/{pid}/stat").read_text()
    return int(text[text.rfind(")") + 2:].split()[19])


def peer_identity(connection, registry_path: Path):
    pid, _uid, _gid = struct.unpack("3i", connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    registry = json.loads(registry_path.read_text())
    entry = registry.get(str(pid))
    if entry is None:
        raise ValueError(f"pid {pid} is not a registered stage process")
    if process_start_ticks(pid) != entry["start_time_ticks"]:
        raise ValueError(f"pid {pid} was reused")
    executable = os.path.realpath(f"/proc/{pid}/exe")
    argv = [part.decode() for part in Path(f"/proc/{pid}/cmdline").read_bytes().rstrip(b"\0").split(b"\0")]
    if executable != entry["executable"] or argv != entry["argv"]:
        raise ValueError(f"pid {pid} executable/argv differ from its exec registration")
    return pid, entry


def serve(connection, registry_path: Path, node: str, output, rejected, lock: threading.Lock) -> None:
    pid = None
    try:
        pid, entry = peer_identity(connection, registry_path)
        stream = connection.makefile("rb")
        sequence = 0
        while True:
            line = stream.readline(65537)
            if not line:
                break
            if len(line) > 65536 or not line.endswith(b"\n"):
                raise ValueError("invalid audit framing")
            record = json.loads(line)
            identity = (record.get("protocol"), record.get("seq"), record.get("job_id"), record.get("attempt_id"),
                        record.get("stage"), record.get("stages"))
            expected = ("heron-audit-v1", sequence, entry["job_id"], entry["attempt_id"], entry["stage"], 4)
            if identity != expected:
                raise ValueError(f"record identity {identity} differs from registration {expected}")
            if process_start_ticks(pid) != entry["start_time_ticks"]:
                raise ValueError("audit peer exited during the connection")
            row = {"at_ns": time.monotonic_ns(), "node": node, "pid": pid, "record": record}
            with lock:
                output.write(json.dumps(row, separators=(",", ":"), allow_nan=False) + "\n")
            sequence += 1
    except Exception as error:  # every rejection is evidence, never silently dropped
        with lock:
            rejected.write(json.dumps({"at_ns": time.monotonic_ns(), "node": node, "pid": pid,
                                       "error": f"{type(error).__name__}: {error}"}) + "\n")
    finally:
        connection.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", type=Path, required=True)
    parser.add_argument("--registry", type=Path, required=True)
    parser.add_argument("--node", required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.socket.exists() or args.out.exists():
        parser.error("socket and output must be fresh")
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(str(args.socket))
    os.chmod(args.socket, 0o666)
    listener.listen(64)
    lock = threading.Lock()
    output = args.out.open("x", buffering=1)
    rejected = args.out.with_suffix(".rejected.jsonl").open("x", buffering=1)
    while True:
        connection, _ = listener.accept()
        threading.Thread(target=serve, args=(connection, args.registry, args.node, output, rejected, lock),
                         daemon=True).start()


if __name__ == "__main__":
    raise SystemExit(main())
