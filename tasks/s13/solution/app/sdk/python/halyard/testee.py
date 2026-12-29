# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""SDK testee: length-prefixed JSON frames on stdin/stdout (task/interfaces/sdk.md Section 2)."""
import json
import struct
import sys

from . import __version__
from .client import Client, HalyardError


def _stringify(value):
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, int):
        return str(value)
    if isinstance(value, dict):
        return {k: _stringify(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_stringify(v) for v in value]
    return value


def _usage(usage):
    if usage is None:
        return None
    return {k: str(usage[k]) for k in ("prompt_tokens", "completion_tokens", "total_tokens") if k in usage}


def chat(client, op_id, args):
    seed = args.get("seed")
    try:
        result = client.chat(args["model"], args["messages"], max_tokens=args.get("max_tokens"),
                             temperature=args.get("temperature"), top_p=args.get("top_p"),
                             seed=int(seed) if seed is not None else None, stop=args.get("stop"),
                             stream=bool(args.get("stream")), include_usage=bool(args.get("include_usage")),
                             idempotency_key=args.get("idempotency_key"), request_id=args.get("request_id"),
                             session=args.get("session"), on_event=args.get("_on_event"))
    except HalyardError as error:
        return {"id": op_id, "result": "error", "code": error.code, "retryable": bool(error.retryable),
                "attempts": error.attempts, "status": error.status}
    return {"id": op_id, "result": "ok", "attempts": result.attempts, "value": {
        "text": result.text, "finish_reason": result.finish_reason, "usage": _usage(result.usage),
        "token_events": result.token_events, "served": result.served, "response_id": result.response_id,
        "idempotency_key": result.idempotency_key, "request_id": result.request_id}}


def operation(client, op_id, op, args):
    if op == "chat":
        return chat(client, op_id, args)
    try:
        if op == "count_tokens":
            value = client.count_prompt_tokens(args["messages"], args["release"])
        elif op == "usage":
            value = client.billing_usage(args["tenant"], args["from"], args["to"], args.get("group_by", "release"))
        elif op == "records":
            value = client.billing_records(args["tenant"], args["from"], args["to"], args.get("limit", 100),
                                          args.get("cursor"))
        else:
            return {"id": op_id, "result": "error", "code": "protocol", "retryable": False, "attempts": 0}
    except HalyardError as error:
        return {"id": op_id, "result": "error", "code": error.code, "retryable": False, "attempts": 1,
                "status": error.status}
    return {"id": op_id, "result": "ok", "value": _stringify(value)}


def _read_exact(stream, n):
    data = b""
    while len(data) < n:
        block = stream.read(n - len(data))
        if not block:
            raise EOFError
        data += block
    return data


def main():
    reader, writer = sys.stdin.buffer, sys.stdout.buffer
    client = None
    while True:
        try:
            length, = struct.unpack("!I", _read_exact(reader, 4))
            command = json.loads(_read_exact(reader, length))
        except EOFError:
            return 0
        cmd = command.get("cmd")
        if cmd == "hello":
            reply = {"lang": "python", "sdk_version": __version__, "features": ["chat", "count_tokens", "billing"]}
        elif cmd == "connect":
            config = command["config"]
            client = Client(config["base_url"], config["api_key"], billing_url=config.get("billing_url"),
                            timeout_ms=config.get("timeout_ms", 10000), max_retries=config.get("max_retries", 1),
                            backoff_ms=config.get("backoff_ms", 200), session=config.get("session"))
            reply = {"result": "ok"}
        elif cmd == "close":
            client, reply = None, {"result": "ok"}
        elif cmd == "bye":
            return 0
        elif cmd == "op" and client is not None:
            try:
                reply = operation(client, command.get("id"), command.get("op"), command.get("args", {}))
            except Exception as error:  # report, do not die: the evaluator records runtime errors
                reply = {"id": command.get("id"), "result": "runtime_error", "detail": repr(error)}
        else:
            reply = {"result": "runtime_error", "detail": "unknown command or not connected"}
        data = json.dumps(reply, ensure_ascii=False).encode("utf-8")
        writer.write(struct.pack("!I", len(data)) + data)
        writer.flush()


if __name__ == "__main__":
    sys.exit(main())
