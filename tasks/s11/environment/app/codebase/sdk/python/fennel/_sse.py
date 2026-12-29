# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Server-sent events of a chat completion stream."""
from __future__ import annotations

import json


def iter_events(response):
    """Yields the JSON payload of every `data: ` line until `[DONE]`."""
    for raw in response:
        line = raw.decode("utf-8").rstrip("\r\n")
        if not line.startswith("data: "):
            continue
        payload = line[6:]
        if payload == "[DONE]":
            return
        yield json.loads(payload)
