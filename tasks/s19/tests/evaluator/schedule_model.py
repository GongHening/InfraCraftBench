"""Independent evaluator model of the canonical S19 pipeline arithmetic.

Written from pipeline.md without importing heron_workload or participant code.
"""
from __future__ import annotations

STAGES = 4
GLOBAL_BATCH = 32
HIDDEN_BYTES = 256 * 4
EVAL_INTERVAL = 40
BUBBLE_WINDOW = 10


def sizes(micro_batches: int) -> list[int]:
    if type(micro_batches) is not int or not 1 <= micro_batches <= GLOBAL_BATCH:
        raise ValueError("micro_batches outside 1..32")
    base, extra = divmod(GLOBAL_BATCH, micro_batches)
    return [base + 1 if j < extra else base for j in range(micro_batches)]


def one_f_one_b(stage: int, micro_batches: int) -> list[tuple[str, int]]:
    warmup = min(STAGES - stage - 1, micro_batches)
    ops = [("F", j) for j in range(warmup)]
    for i in range(micro_batches - warmup):
        ops += [("F", warmup + i), ("B", i)]
    return ops + [("B", j) for j in range(micro_batches - warmup, micro_batches)]


def gpipe(stage: int, micro_batches: int) -> list[tuple[str, int]]:
    return [("F", j) for j in range(micro_batches)] + [("B", j) for j in range(micro_batches)]


def canonical(schedule: str, stage: int, micro_batches: int) -> list[tuple[str, int]]:
    if schedule == "1f1b":
        return one_f_one_b(stage, micro_batches)
    if schedule == "gpipe":
        return gpipe(stage, micro_batches)
    raise ValueError("unknown schedule " + repr(schedule))


def inflight_bound(stage: int, micro_batches: int) -> int:
    return min(STAGES - stage, micro_batches)


def max_inflight(ops) -> int:
    live = peak = 0
    for kind, _ in ops:
        live += 1 if kind == "F" else -1
        peak = max(peak, live)
    return peak


def payload_bytes(rows: int, seq_len: int) -> int:
    return rows * seq_len * HIDDEN_BYTES


def checkpoint_steps(max_steps: int, interval: int) -> list[int]:
    return [c for c in range(max_steps) if (c + 1) % interval == 0 or c + 1 == max_steps]


def eval_steps(max_steps: int) -> list[int]:
    return [t for t in range(max_steps) if (t + 1) % EVAL_INTERVAL == 0 or t + 1 == max_steps]


def fmt(ops) -> str:
    return " ".join(f"{kind}{mb}" for kind, mb in ops)
