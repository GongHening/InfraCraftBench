# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Participant implementation of task/interfaces/idtrain.pyi belongs here.

No default success, in-memory fake runner, or no-op persistence is provided.
"""
from dataclasses import dataclass, field
from typing import Any


@dataclass
class Context:
    job_id: str
    attempt_id: str
    seed: int
    max_steps: int
    rank: int = 0
    world_size: int = 1
    grad_accum: int = 8
    resumed_from_step: int | None = None
    skip_ranges: list[list[int]] = field(default_factory=list)


def _missing() -> Any:
    raise NotImplementedError("Implement the F3-D3 idtrain contract")


def init() -> Context:
    return _missing()


def data_loader(name: str, seq_len: int, micro_batch: int) -> Any:
    return _missing()


def restore(state: dict[str, Any], step: int | None = None) -> int:
    return _missing()


def checkpoint(step: int, state: dict[str, Any]) -> None:
    _missing()


def log(step: int, metrics: dict[str, float]) -> None:
    _missing()


def should_stop() -> bool:
    return _missing()


def finish() -> None:
    _missing()
