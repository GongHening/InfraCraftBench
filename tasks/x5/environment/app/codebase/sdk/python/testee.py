#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Testee protocol adapter of sdk.md section 6 for the Python SDK."""
from __future__ import annotations

import base64
import json
import struct
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from twinlake import Client, Config, TwinlakeError, __version__  # noqa: E402

MAX_FRAME = 1 << 20


def read_exact(stream, count: int) -> bytes:
    data = b""
    while len(data) < count:
        block = stream.read(count - len(data))
        if not block:
            raise EOFError
        data += block
    return data


def send(stream, value: dict) -> None:
    data = json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
    stream.write(struct.pack("!I", len(data)) + data)
    stream.flush()


def run_op(client: Client, op: str, args: dict) -> dict:
    if op == "put_object":
        return client.put_object(args["namespace"], args["key"], base64.b64decode(args["data_b64"], validate=True),
                                 args.get("idempotency_key"), args.get("traceparent"))
    if op == "get_object":
        return client.get_object(args["namespace"], args["key"])
    if op == "chat":
        return client.chat(args["model"], args["messages"], args["max_tokens"], args["seed"], args.get("temperature"),
                           args.get("request_id"), args.get("idempotency_key"), args.get("traceparent"))
    if op == "usage":
        return client.usage()
    if op == "balance":
        return client.balance()
    if op == "routes":
        return client.route_view()
    raise ValueError("unknown op " + op)


def main() -> int:
    stdin, stdout = sys.stdin.buffer, sys.stdout.buffer
    client = None
    while True:
        try:
            (length,) = struct.unpack("!I", read_exact(stdin, 4))
            if length > MAX_FRAME:
                return 2
            command = json.loads(read_exact(stdin, length).decode("utf-8"))
        except EOFError:
            return 0
        kind = command.get("cmd")
        if kind == "hello":
            send(stdout, {"lang": "python", "protocol": "twl-sdk-testee-v1", "sdk_version": __version__})
        elif kind == "configure":
            client = Client(Config.from_dict(command["config"]))
            send(stdout, {"result": "ok"})
        elif kind == "close":
            send(stdout, {"result": "ok"})
            return 0
        elif kind == "op":
            identity = command.get("id")
            try:
                if client is None:
                    raise ValueError("configure first")
                value = run_op(client, command["op"], command.get("args", {}))
                send(stdout, {"id": identity, "result": "ok", "value": value, "attempts": value.pop("_attempts", [])})
            except TwinlakeError as error:
                send(stdout, {"id": identity, "result": "error", "error": error.as_dict(),
                              "attempts": error.extra.get("_attempts", [])})
            except NotImplementedError as error:
                print("not implemented: %s" % error, file=sys.stderr)
                send(stdout, {"id": identity, "result": "error", "attempts": [],
                              "error": {"code": "NOT_IMPLEMENTED", "definite": True, "retryable": False,
                                        "http_status": None, "region": None, "epoch": None}})
        else:
            send(stdout, {"result": "error", "error": {"code": "BAD_COMMAND"}})


if __name__ == "__main__":
    raise SystemExit(main())
