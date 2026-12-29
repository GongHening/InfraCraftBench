#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Local stand-in for the evaluator audit collector (development only).

Accepts the immutable scripts' audit connections on a UNIX socket and appends each
record with a receive timestamp to a JSONL file. It performs none of the evaluator's
peer, script-hash or sequence validation and is never part of the graded system.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import socket
import threading
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", type=Path, default=Path("/run/rlpost/audit.sock"))
    parser.add_argument("--out", type=Path, default=Path("audit-dev.jsonl"))
    args = parser.parse_args()
    if args.socket.exists():
        args.socket.unlink()
    args.socket.parent.mkdir(parents=True, exist_ok=True)
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(str(args.socket))
    os.chmod(args.socket, 0o666)
    listener.listen(64)
    lock = threading.Lock()
    sink = args.out.open("a", encoding="utf-8")

    def serve(connection):
        with connection, connection.makefile("rb") as stream:
            for line in stream:
                record = json.loads(line)
                with lock:
                    sink.write(json.dumps({"at_ns": time.monotonic_ns(), "record": record}) + "\n")
                    sink.flush()

    while True:
        connection, _ = listener.accept()
        threading.Thread(target=serve, args=(connection,), daemon=True).start()


if __name__ == "__main__":
    main()
