#!/usr/bin/env python3
"""Evaluator-only audit collector with Linux peer PID/start-time validation.

This is a usable protocol component, not a VM/fault-volume driver.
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


def process_start_ticks(pid):
    text = Path(f"/proc/{pid}/stat").read_text()
    return int(text[text.rfind(")") + 2:].split()[19])


def peer(connection, registry):
    pid, uid, gid = struct.unpack("3i", connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    entries = json.loads(registry.read_text())
    if str(pid) not in entries:
        raise ValueError("unregistered audit peer")
    expected = entries[str(pid)]
    if process_start_ticks(pid) != expected["start_time_ticks"]:
        raise ValueError("reused PID")
    executable = os.path.realpath(f"/proc/{pid}/exe")
    argv = Path(f"/proc/{pid}/cmdline").read_bytes().rstrip(b"\0").split(b"\0")
    if executable != expected["executable"] or [x.decode() for x in argv] != expected["argv"]:
        raise ValueError("unapproved executable/argv")
    script = Path(f"/proc/{pid}/root") / expected["script"].lstrip("/")
    if hashlib.sha256(script.read_bytes()).hexdigest() != expected["script_sha256"]:
        raise ValueError("workload hash mismatch")
    return pid, expected


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--socket", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--registry", type=Path, required=True)
    args = parser.parse_args()
    if args.socket.exists() or args.out.exists():
        parser.error("fresh socket/output required")
    lock = threading.Lock()
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(str(args.socket))
    os.chmod(args.socket, 0o660)
    listener.listen(32)
    output = args.out.open("x", buffering=1)
    rejected = args.out.with_suffix(".rejected.jsonl").open("x", buffering=1)
    def handle(connection):
        try:
            pid, registered = peer(connection, args.registry)
            stream = connection.makefile("rb")
            sequence = 0
            while True:
                line = stream.readline(65537)
                if not line:
                    break
                if len(line) > 65536 or not line.endswith(b"\n"):
                    raise ValueError("invalid audit framing")
                record = json.loads(line)
                if (record["seq"], record["job_id"], record["attempt_id"], record["rank"], record["W"]) != (sequence, registered["job_id"], registered["attempt_id"], registered["rank"], registered["world_size"]):
                    raise ValueError("audit identity/sequence mismatch")
                if process_start_ticks(pid) != registered["start_time_ticks"]:
                    raise ValueError("audit peer no longer alive")
                with lock:
                    output.write(json.dumps({"at_ns": time.monotonic_ns(), "pid": pid, "node": registered["node"], "record": record}, allow_nan=False) + "\n")
                sequence += 1
        except Exception as error:
            with lock:
                rejected.write(json.dumps({"at_ns": time.monotonic_ns(), "error": str(error)}) + "\n")
        finally:
            connection.close()
    while True:
        connection, _ = listener.accept()
        threading.Thread(target=handle, args=(connection,), daemon=True).start()


if __name__ == "__main__":
    main()
