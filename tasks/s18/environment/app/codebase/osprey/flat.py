# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Flat bucket layout used by the replicated engine (osprey-flat-v1).

Parameters are packed in ``named_parameters()`` order into one float32 buffer,
each starting on a 64-element boundary so that Gloo transfers stay cache-line
aligned. The gradient bucket and the checkpoint digest helpers share it.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import math

ALIGN = 64
FLOAT_BYTES = 4


def align_up(offset: int, alignment: int = ALIGN) -> int:
    """Round ``offset`` up to the next alignment boundary."""
    return offset + (alignment - offset % alignment)


@dataclass(frozen=True)
class Entry:
    name: str
    offset: int
    numel: int
    shape: tuple

    @property
    def end(self) -> int:
        return self.offset + self.numel


class FlatLayout:
    def __init__(self, entries: list[Entry], total: int):
        self.entries = entries
        self.total = total
        self.by_name = {entry.name: entry for entry in entries}

    @classmethod
    def from_shapes(cls, named_shapes) -> "FlatLayout":
        entries, offset = [], 0
        for name, shape in named_shapes:
            numel = math.prod(shape)
            entries.append(Entry(name, offset, numel, tuple(shape)))
            offset = align_up(offset + numel)
        return cls(entries, offset)

    @classmethod
    def from_module(cls, module) -> "FlatLayout":
        return cls.from_shapes((name, tuple(p.shape)) for name, p in module.named_parameters())

    def view(self, flat, name: str):
        entry = self.by_name[name]
        return flat[entry.offset:entry.end].view(entry.shape)

    def describe(self) -> dict:
        return {"format": "osprey-flat-v1", "align": ALIGN, "total": self.total,
                "entries": [[e.name, e.offset, e.numel] for e in self.entries]}

    def digest(self) -> str:
        text = ";".join(f"{e.name}:{e.offset}:{e.numel}" for e in self.entries)
        return hashlib.sha256(text.encode()).hexdigest()


def partition(count: int, parts: int) -> list[tuple[int, int]]:
    """Split ``[0, count)`` into ``parts`` contiguous ranges for parallel readers."""
    if parts < 1:
        raise ValueError("parts must be positive")
    per = count // parts
    return [(index * per, min(count, (index + 1) * per)) for index in range(parts)]
