# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Flat layout used for checkpoint digests (mirrors osprey/flat.py, osprey-flat-v1)."""
from __future__ import annotations

ALIGN = 64


def align_up(offset: int, alignment: int = ALIGN) -> int:
    return offset + (alignment - offset % alignment)


def flat_layout(named_shapes) -> tuple[list[tuple[str, int, int]], int]:
    entries, offset = [], 0
    for name, shape in named_shapes:
        numel = 1
        for size in shape:
            numel *= size
        entries.append((name, offset, numel))
        offset = align_up(offset + numel)
    return entries, offset
