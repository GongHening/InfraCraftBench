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
    """Fill then drain, accumulating gradients in ascending micro-batch order."""
    if micro_batches < 1:
        raise ValueError("at least one micro-batch is required")
    ops = [Op(FORWARD, j) for j in range(micro_batches)]
    ops += [Op(BACKWARD, j) for j in range(micro_batches)]
    return ops


def one_f_one_b(stages: int, stage: int, micro_batches: int) -> list[Op]:
    if not 0 <= stage < stages or micro_batches < 1:
        raise ValueError("invalid pipeline dimensions")
    warmup = min(stages - 1 - stage, micro_batches)
    ops = [Op(FORWARD, mb) for mb in range(warmup)]
    for mb in range(micro_batches - warmup):
        ops.extend((Op(FORWARD, warmup + mb), Op(BACKWARD, mb)))
    ops.extend(Op(BACKWARD, mb) for mb in range(micro_batches - warmup, micro_batches))
    return ops


SCHEDULES = {"gpipe": gpipe, "1f1b": one_f_one_b}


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
