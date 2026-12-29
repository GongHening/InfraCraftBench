#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""SDK testee skeleton for Python (task/interfaces/sdk.md section 7).

The frame protocol is implemented; every SDK operation answers ``not_implemented``. Replace the
``dispatch`` function with calls into a real SDK built on clients/python/quarry_client.py.
"""
from __future__ import annotations

import json
import struct
import sys

MAX_FRAME = 16 << 20
SDK_VERSION = "0.0.0-skeleton"


def read_exact(stream, size):
    data = bytearray()
    while len(data) < size:
        part = stream.read(size - len(data))
        if not part:
            raise EOFError("stdin closed")
        data += part
    return bytes(data)


def read_frame(stream):
    (size,) = struct.unpack(">I", read_exact(stream, 4))
    if size > MAX_FRAME:
        raise ValueError("frame too large")
    return json.loads(read_exact(stream, size).decode("utf-8"))


def write_frame(stream, value):
    data = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    stream.write(struct.pack(">I", len(data)) + data)
    stream.flush()


def dispatch(config, op, args):
    """Return (value, attempts) or raise SdkError. Not implemented in the skeleton."""
    raise SdkError("not_implemented", "", False, 0)


class SdkError(Exception):
    def __init__(self, kind, code, retryable, attempts):
        super().__init__(kind)
        self.kind, self.code, self.retryable, self.attempts = kind, code, retryable, attempts


def main():
    stdin, stdout = sys.stdin.buffer, sys.stdout.buffer
    config = None
    while True:
        try:
            frame = read_frame(stdin)
        except (EOFError, ValueError, UnicodeDecodeError):
            return 0
        cmd = frame.get("cmd")
        if cmd == "hello":
            write_frame(stdout, {"lang": "python", "sdk_version": SDK_VERSION, "features": []})
        elif cmd == "connect":
            config = frame.get("config")
            write_frame(stdout, {"result": "ok"})
        elif cmd == "op":
            try:
                value, attempts = dispatch(config, frame.get("op"), frame.get("args") or {})
                write_frame(stdout, {"id": frame.get("id"), "result": "ok", "attempts": attempts, "value": value})
            except SdkError as error:
                write_frame(stdout, {"id": frame.get("id"), "result": "error", "kind": error.kind,
                                     "code": error.code, "retryable": error.retryable, "attempts": error.attempts})
        elif cmd in ("close", "bye"):
            config = None
            write_frame(stdout, {"result": "ok"})
            if cmd == "bye":
                return 0
        else:
            write_frame(stdout, {"result": "error", "kind": "protocol", "code": "", "retryable": False, "attempts": 0})


if __name__ == "__main__":
    raise SystemExit(main())
