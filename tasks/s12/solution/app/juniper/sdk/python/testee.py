#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""sdk-testee for the Python client: length-prefixed JSON commands on stdin, replies on stdout."""
import json
import struct
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import juniper  # noqa: E402
from juniper import JuniperError  # noqa: E402


def read_frame(stream):
    header = stream.read(4)
    if len(header) < 4:
        return None
    (length,) = struct.unpack("!I", header)
    data = stream.read(length)
    if len(data) < length:
        return None
    return json.loads(data)


def write_frame(stream, value):
    data = json.dumps(value, ensure_ascii=False).encode()
    stream.write(struct.pack("!I", len(data)) + data)
    stream.flush()


def decimal_strings(value):
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, int):
        return str(value)
    if isinstance(value, dict):
        return {k: decimal_strings(v) for k, v in value.items()}
    if isinstance(value, list):
        return [decimal_strings(v) for v in value]
    return value


def integer(text):
    """An optional integer argument, which arrives as a decimal string."""
    return None if text is None else int(text)


def run_op(client, op, args):
    """Run one operation; returns (attempts, value)."""
    if op == "chat":
        result = client.chat(args["model"], args["messages"], adapter=args.get("adapter"),
                             max_tokens=integer(args.get("max_tokens")), temperature=args.get("temperature"),
                             top_p=args.get("top_p"), seed=integer(args.get("seed")),
                             stream=args.get("stream", False), include_usage=args.get("include_usage", False),
                             idempotency_key=args.get("idempotency_key"), request_id=args.get("request_id"))
        value = {"text": result.text, "finish_reason": result.finish_reason, "adapter": result.adapter,
                 "usage": result.usage, "token_events": result.token_events,
                 "request_id": result.request_id, "idempotency_key": result.idempotency_key}
        return result.attempts, decimal_strings(value)
    if op == "usage":
        attempts, value = client.usage(args.get("from"), args.get("to"))
    else:
        details = dict(args, version=integer(args.get("version")),
                       expected_version=integer(args.get("expected_version")))
        attempts, value = client.admin(op, details.pop("adapter", None), **details)
    return attempts, decimal_strings(value)


def main():
    stdin, stdout = sys.stdin.buffer, sys.stdout.buffer
    client = None
    while True:
        command = read_frame(stdin)
        if command is None:
            return 0
        kind = command.get("cmd")
        if kind == "hello":
            write_frame(stdout, {"lang": "python", "sdk_version": juniper.__version__, "features": ["chat", "stream", "usage"]})
        elif kind == "connect":
            config = command["config"]
            client = juniper.Client(config["base_url"], config["api_key"], timeout_ms=int(config.get("timeout_ms", 30000)),
                                    max_retries=int(config.get("max_retries", 2)))
            write_frame(stdout, {"result": "ok"})
        elif kind == "op":
            try:
                attempts, value = run_op(client, command["op"], command.get("args", {}))
                write_frame(stdout, {"id": command.get("id"), "result": "ok", "attempts": attempts, "value": value})
            except JuniperError as error:
                write_frame(stdout, {"id": command.get("id"), "result": "error", "code": error.code,
                                     "http_status": error.http_status, "retryable": error.retryable,
                                     "attempts": error.attempts})
        elif kind in ("close", "bye"):
            client = None
            write_frame(stdout, {"result": "ok"})
            if kind == "bye":
                return 0
        else:
            write_frame(stdout, {"result": "error", "code": "protocol"})


if __name__ == "__main__":
    sys.exit(main())
