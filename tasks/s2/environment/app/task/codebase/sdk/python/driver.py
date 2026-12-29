#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import json
import struct
import sys
from cinder import Client


def read_exact(size):
    data = bytearray()
    while len(data) < size:
        block = sys.stdin.buffer.read(size-len(data))
        if not block:
            raise EOFError()
        data.extend(block)
    return bytes(data)


def main():
    client = None
    while True:
        try:
            n, = struct.unpack("!I", read_exact(4))
            if n > 1048576:
                raise ValueError("frame too large")
            command = json.loads(read_exact(n))
        except EOFError:
            return
        name = command["cmd"]
        if name == "bye":
            return
        if name == "hello":
            result = dict(lang="python", sdk_version="cinder-0.8", optional_features=["billing_usage"])
        elif name == "connect":
            client = Client(command["config"])
            result = dict(result="ok")
        elif name == "close":
            client = None
            result = dict(result="ok")
        elif name == "op":
            try:
                result = client.billing(command["args"]) if command["op"] == "usage" else client.chat(command["args"])
            except Exception as exc:
                result = dict(result="runtime_error", detail=str(exc))
            result["id"] = command["id"]
        else:
            result = dict(result="runtime_error", detail="unknown command")
        data = json.dumps(result, separators=(",", ":")).encode()
        sys.stdout.buffer.write(struct.pack("!I", len(data)) + data)
        sys.stdout.buffer.flush()


if __name__ == "__main__":
    main()
