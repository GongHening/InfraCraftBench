"""Evaluator-only files, and the inventory entry of the tenant whose quota is rebalanced."""
from __future__ import annotations

import json
import os
from pathlib import Path


def rebalance_account(probe, key, balance):
    # Alternating letters and digits cannot merge. One user turn adds four
    # template tokens, and max_tokens=1 makes the total independent of EOS.
    limit = 100 * (probe["content_bytes"] + 5)
    return {"key": key, "quota": {"inference_tokens": str(limit)}, "initial_nanos": balance}


def write_private(path: Path, payload):
    """Create one new file that only the evaluator can read."""
    raw = payload if isinstance(payload, bytes) else (json.dumps(payload, indent=2) + "\n").encode()
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(raw)
