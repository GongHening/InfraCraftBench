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


def run_op(client, op, args):
    if op == "chat":
        seed = args.get("seed")
        result = client.chat(args["model"], args["messages"], adapter=args.get("adapter"),
                             max_tokens=int(args["max_tokens"]) if args.get("max_tokens") is not None else None, temperature=args.get("temperature"),
                             top_p=args.get("top_p"), seed=int(seed) if seed is not None else None,
                             stream=args.get("stream", False), include_usage=args.get("include_usage", False),
                             idempotency_key=args.get("idempotency_key"), request_id=args.get("request_id"))
        value = {"text": result.text, "finish_reason": result.finish_reason, "adapter": decimal_strings(result.adapter),
                 "usage": decimal_strings(result.usage), "token_events": result.token_events,
                 "request_id": result.request_id, "idempotency_key": result.idempotency_key}
        return result.attempts, value
    if op == "usage":
        return 1, decimal_strings(client.usage(args.get("from"), args.get("to")))
    if op in ("publish", "set_latest", "delete_version", "pin", "unpin"):
        params = dict(args)
        for field in ("version", "expected_version"):
            if field in params:
                params[field] = int(params[field])
        attempts, value = client.admin(op, **params)
        return attempts, decimal_strings(value)
    raise JuniperError("unsupported", 0, False, attempts=0, message="operation %s is not supported" % op)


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
