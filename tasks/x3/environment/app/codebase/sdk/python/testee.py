#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""sdk-testee for the Python SDK: length-prefixed JSON frames on stdin/stdout (sdk.md)."""
from __future__ import annotations

import json
from pathlib import Path
import struct
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import rlpost_sdk  # noqa: E402


def read_frame(stream):
    prefix = stream.read(4)
    if len(prefix) < 4:
        return None
    size = struct.unpack(">I", prefix)[0]
    if not 1 <= size <= 4194304:
        raise ValueError("invalid frame size")
    data = stream.read(size)
    if len(data) != size:
        raise ValueError("truncated frame")
    return json.loads(data.decode("utf-8"))


def write_frame(stream, value):
    data = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    stream.write(struct.pack(">I", len(data)) + data)
    stream.flush()


def normalize(value):
    if isinstance(value, bool) or value is None or isinstance(value, (str, float)):
        return value
    if isinstance(value, int):
        return str(value)
    if isinstance(value, list):
        return [normalize(v) for v in value]
    return {k: normalize(v) for k, v in value.items()}


def main():
    source, sink = sys.stdin.buffer, sys.stdout.buffer
    client = None
    while True:
        frame = read_frame(source)
        if frame is None:
            return 0
        command = frame.get("cmd")
        if command == "hello":
            write_frame(sink, {"lang": "python", "sdk_version": rlpost_sdk.SDK_VERSION})
        elif command == "connect":
            try:
                client = rlpost_sdk.Client(frame.get("config", {}))
                write_frame(sink, {"result": "ok"})
            except rlpost_sdk.SDKError as error:
                write_frame(sink, {"result": "error", "code": error.code, "retryable": False, "attempts": 0, "http_status": 0})
        elif command in ("close", "bye"):
            client = None
            write_frame(sink, {"result": "ok"})
            if command == "bye":
                return 0
        elif command == "op":
            identifier = frame.get("id")
            try:
                if client is None:
                    raise rlpost_sdk.SDKError("INVALID_STATE", False, 0)
                value, attempts, status = client.call(frame.get("op"), frame.get("args", {}))
                write_frame(sink, {"id": identifier, "result": "ok", "value": normalize(value),
                                   "attempts": attempts, "http_status": status})
            except rlpost_sdk.SDKError as error:
                write_frame(sink, {"id": identifier, "result": "error", "code": error.code, "retryable": error.retryable,
                                   "attempts": error.attempts, "http_status": error.http_status})
        else:
            write_frame(sink, {"result": "error", "code": "INVALID_ARGUMENT", "retryable": False, "attempts": 0,
                               "http_status": 0})


if __name__ == "__main__":
    sys.exit(main())
