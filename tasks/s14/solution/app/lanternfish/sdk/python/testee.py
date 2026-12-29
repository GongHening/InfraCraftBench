#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""SDK testee: framed JSON commands on stdin, framed results on stdout (interfaces/sdk.md §6)."""
import json
import struct
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lanternfish  # noqa: E402


def read_frame(stream):
    header = stream.read(4)
    if len(header) < 4:
        return None
    (length,) = struct.unpack("!I", header)
    if length > 1 << 20:
        raise ValueError("frame too large")
    data = stream.read(length)
    if len(data) < length:
        return None
    return json.loads(data)


def write_frame(stream, value):
    data = json.dumps(value, separators=(",", ":")).encode("utf-8")
    stream.write(struct.pack("!I", len(data)) + data)
    stream.flush()


def decimal(value):
    return None if value is None else str(value)


def chat_value(result):
    usage = result.get("usage") or {}
    details = usage.get("prompt_tokens_details") or {}
    return {
        "text": result["text"],
        "finish_reason": result["finish_reason"],
        "usage": {
            "prompt_tokens": decimal(usage.get("prompt_tokens", 0)),
            "completion_tokens": decimal(usage.get("completion_tokens", 0)),
            "total_tokens": decimal(usage.get("total_tokens", 0)),
            "cached_tokens": decimal(details.get("cached_tokens", 0)),
            "shared_cached_tokens": decimal(details.get("shared_cached_tokens", 0)),
        },
        "token_events": result["token_events"],
        "request_id": result["request_id"],
    }


def usage_value(body):
    fields = ("requests", "prompt_tokens", "cached_tokens", "shared_cached_tokens", "completion_tokens", "charge_nano")
    value = {"tenant_id": decimal(body.get("tenant_id")), "from": decimal(body.get("from")), "to": decimal(body.get("to"))}
    for field in fields:
        value[field] = decimal(body.get(field, 0))
    return value


def run_op(client, op, args):
    if op == "chat":
        result = client.chat(args["messages"], model=args.get("model", "sim-7b-v1"),
                             max_tokens=args.get("max_tokens", 64), temperature=args.get("temperature", 1.0),
                             top_p=args.get("top_p", 1.0), seed=int(args.get("seed", "0")),
                             stream=bool(args.get("stream", False)), include_usage=bool(args.get("include_usage", True)),
                             prompt_ref=args.get("prompt_ref"), request_id=args.get("request_id"))
        return result["attempts"], chat_value(result)
    if op == "whoami":
        body = client.whoami()
        return body["attempts"], {"tenant_id": decimal(body.get("tenant_id")), "name": body.get("name"),
                                  "shared_opt_in": bool(body.get("shared_opt_in")), "key_id": body.get("key_id")}
    if op == "usage":
        body = client.usage(int(args["from"]), int(args["to"]), args.get("tenant_id"))
        return body["attempts"], usage_value(body)
    if op == "shared_hits":
        rows, attempts = client.shared_hits(args["from_ms"], args["to_ms"], args.get("tenant_id"))
        return attempts, [{k: decimal(v) if type(v) is int else v for k, v in row.items()} for row in rows]
    raise lanternfish.LanternfishError("invalid_request", "unsupported operation " + str(op))


def main():
    stdin, stdout = sys.stdin.buffer, sys.stdout.buffer
    client = None
    while True:
        command = read_frame(stdin)
        if command is None:
            return 0
        cmd = command.get("cmd")
        if cmd == "hello":
            write_frame(stdout, {"lang": "python", "sdk_version": lanternfish.__version__, "features": ["chat", "whoami", "usage", "shared_hits"]})
        elif cmd == "connect":
            config = command["config"]
            client = lanternfish.Client(config["base_urls"], config["api_key"], timeout_ms=config.get("timeout_ms", 30000),
                                        max_retries=config.get("max_retries", 1),
                                        backoff_base_ms=config.get("backoff_base_ms", 200),
                                        backoff_max_ms=config.get("backoff_max_ms", 2000))
            write_frame(stdout, {"result": "ok"})
        elif cmd == "close":
            client = None
            write_frame(stdout, {"result": "ok"})
        elif cmd == "bye":
            return 0
        elif cmd == "op":
            identifier = command.get("id")
            try:
                if client is None:
                    raise lanternfish.LanternfishError("invalid_request", "connect first")
                attempts, value = run_op(client, command.get("op"), command.get("args") or {})
                write_frame(stdout, {"id": identifier, "result": "ok", "attempts": attempts, "value": value})
            except lanternfish.LanternfishError as exc:
                write_frame(stdout, {"id": identifier, "result": "error", "code": exc.code, "status": exc.status,
                                     "retryable": exc.retryable, "attempts": exc.attempts})
            except Exception as exc:  # malformed responses surface as protocol errors
                write_frame(stdout, {"id": identifier, "result": "error", "code": "protocol", "status": 0,
                                     "retryable": False, "attempts": 0, "detail": type(exc).__name__})
        else:
            write_frame(stdout, {"result": "error", "code": "invalid_request", "detail": "unknown command"})


if __name__ == "__main__":
    sys.exit(main())
