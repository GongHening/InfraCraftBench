# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Splitting the global batch into micro-batches."""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Slice:
    index: int
    start: int
    rows: int

    @property
    def stop(self) -> int:
        return self.start + self.rows


def plan(global_batch: int, micro_batch_size: int) -> list[Slice]:
    """Fixed-size micro-batches; the last one takes whatever is left over."""
    if global_batch < 1 or micro_batch_size < 1:
        raise ValueError("batch sizes must be positive")
    count = -(-global_batch // micro_batch_size)
    slices = []
    for index in range(count):
        start = index * micro_batch_size
        rows = min(micro_batch_size, global_batch - start)
        slices.append(Slice(index, start, rows))
    return slices


def rows(slices: list[Slice]) -> list[int]:
    return [item.rows for item in slices]


def receive_shape(micro_batch_size: int, seq_len: int, width: int = 256) -> tuple[int, int, int]:
    """Buffer shape for activations and activation gradients on a stage link."""
    return (micro_batch_size, seq_len, width)
