#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""sdk-testee for the Python SDK (interfaces/sdk.md Section 4): JSON lines on stdin and stdout."""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import fennel  # noqa: E402


def as_strings(usage):
    if not usage:
        return None
    return {k: str(usage[k]) for k in ("prompt_tokens", "completion_tokens", "total_tokens") if k in usage}


def run_chat(client, cmd):
    body = dict(cmd["body"])
    if "seed" in body and body["seed"] is not None:
        body["seed"] = int(body["seed"])
    stream = bool(body.pop("stream", False))
    request_id = cmd.get("request_id")
    cancel_after = cmd.get("cancel_after_events")
    if not stream:
        try:
            done = client.chat.create(request_id=request_id, **body)
        except fennel.FennelError as exc:
            return error(cmd, exc)
        return {"id": cmd["id"], "result": "ok", "request_id": done.request_id, "events": None, "content": done.content,
                "finish_reason": done.finish_reason, "usage": as_strings(done.usage), "attempts": done.attempts}
    chat = client.chat.stream(request_id=request_id, **body)
    events = []
    try:
        for text in chat:
            events.append(text)
            if cancel_after is not None and len(events) >= cancel_after:
                chat.close()
                return {"id": cmd["id"], "result": "cancelled", "events": events, "attempts": chat.attempts}
    except fennel.FennelError as exc:
        return error(cmd, exc)
    return {"id": cmd["id"], "result": "ok", "request_id": chat.request_id, "events": events, "content": None,
            "finish_reason": chat.finish_reason, "usage": as_strings(chat.usage), "attempts": chat.attempts}


def error(cmd, exc):
    return {"id": cmd["id"], "result": "error", "code": exc.code, "status": getattr(exc, "status", None),
            "error_code": getattr(exc, "error_code", None), "events": exc.events, "attempts": exc.attempts}


def main():
    client = None
    for line in sys.stdin:
        if not line.strip():
            continue
        cmd = json.loads(line)
        name = cmd.get("cmd")
        if name == "hello":
            answer = {"ok": True, "lang": "python", "sdk_version": fennel.__version__}
        elif name == "configure":
            kwargs = {}
            if cmd.get("max_retries") is not None:
                kwargs["max_retries"] = int(cmd["max_retries"])
            if cmd.get("idle_timeout_ms") is not None:
                kwargs["idle_timeout"] = cmd["idle_timeout_ms"] / 1000.0
            client = fennel.Client(cmd["base_url"], cmd["api_key"], **kwargs)
            answer = {"ok": True}
        elif name == "chat":
            answer = run_chat(client, cmd)
        elif name == "bye":
            print(json.dumps({"ok": True}), flush=True)
            return 0
        else:
            answer = {"ok": False, "error": "unknown command"}
        print(json.dumps(answer, ensure_ascii=False), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
