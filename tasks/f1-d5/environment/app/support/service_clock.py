# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The application clock defined by task/interfaces/deploy.md."""
import os
from pathlib import Path
import time


def read():
    """Return integer (Unix nanoseconds, monotonic nanoseconds)."""
    offset = 0
    if path := os.environ.get("F1D5_WALL_SOURCE"):
        raw = Path(path).read_bytes()
        offset = int(raw)
        if str(offset).encode() != raw or not -200_000_000 <= offset <= 200_000_000:
            raise ValueError("invalid F1D5_WALL_SOURCE offset")
    return time.time_ns() + offset, time.monotonic_ns()
