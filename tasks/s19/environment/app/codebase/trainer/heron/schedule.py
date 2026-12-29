# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Pipeline schedules expressed as per-stage operation lists."""
from __future__ import annotations

from dataclasses import dataclass

FORWARD = "F"
BACKWARD = "B"


@dataclass(frozen=True)
class Op:
    kind: str
    microbatch: int

    def __str__(self) -> str:
        return "%s%d" % (self.kind, self.microbatch)


def gpipe(stages: int, stage: int, micro_batches: int) -> list[Op]:
    """Fill-drain: every forward first, then the backwards newest-first.

    Running backwards from the newest micro-batch releases the most recently
    allocated activations first, which keeps the allocator's free list warm.
    """
    if micro_batches < 1:
        raise ValueError("at least one micro-batch is required")
    ops = [Op(FORWARD, j) for j in range(micro_batches)]
    ops += [Op(BACKWARD, j) for j in reversed(range(micro_batches))]
    return ops


SCHEDULES = {"gpipe": gpipe}


def build(name: str, stages: int, stage: int, micro_batches: int) -> list[Op]:
    try:
        factory = SCHEDULES[name]
    except KeyError:
        raise ValueError("unknown schedule %r" % (name,)) from None
    return factory(stages, stage, micro_batches)


def peak_inflight(ops: list[Op]) -> int:
    """Largest number of micro-batches forwarded but not yet backwarded."""
    live, peak = 0, 0
    for op in ops:
        live += 1 if op.kind == FORWARD else -1
        peak = max(peak, live)
    return peak


def describe(ops: list[Op]) -> str:
    return " ".join(str(op) for op in ops)
