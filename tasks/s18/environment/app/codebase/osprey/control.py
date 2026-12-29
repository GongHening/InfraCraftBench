# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Control-plane plumbing between ranks and the controller."""
from __future__ import annotations

import json
import logging
import os
from pathlib import Path
import time
import urllib.error
import urllib.request

LOG = logging.getLogger("osprey.control")
CONTROL_DIR = Path(os.environ.get("OSPREY_CONTROL_DIR", "/data/osprey/control"))


def stop_requested(ctx) -> bool:
    """The agent drops ``<job>.stop`` into the node-local control directory on cancel."""
    return (CONTROL_DIR / f"{ctx.job_id}.stop").exists()


def _post(ctx, path: str, payload: dict, timeout: float = 5.0) -> None:
    body = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode()
    request = urllib.request.Request(ctx.api + path, data=body, method="POST",
                                     headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        response.read()


def push_metrics(ctx, step: int, metrics: dict, tokens: int) -> None:
    payload = {"attempt_id": ctx.attempt_id, "rank": ctx.rank, "step": step,
               "metrics": {**metrics, "tokens": tokens}, "unix_ms": int(time.time() * 1000)}
    try:
        _post(ctx, f"/internal/jobs/{ctx.job_id}/metrics", payload)
    except (OSError, urllib.error.URLError) as error:
        LOG.warning("metrics push failed at step %d: %s", step, error)


def push_event(ctx, kind: str, detail: dict) -> None:
    payload = {"type": kind, "attempt_id": ctx.attempt_id, "rank": ctx.rank, "detail": detail}
    try:
        _post(ctx, f"/internal/jobs/{ctx.job_id}/events", payload)
    except (OSError, urllib.error.URLError) as error:
        LOG.warning("event push %s failed: %s", kind, error)
