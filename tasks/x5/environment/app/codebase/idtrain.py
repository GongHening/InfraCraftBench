# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Participant implementation of task/interfaces/idtrain.pyi (training.md section 2) belongs here.

No default success, in-memory fake runner or no-op persistence is provided: every call fails until implemented.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class Context:
    job_id: str
    attempt_id: str
    seed: int
    max_steps: int
    rank: int = 0
    world_size: int = 2
    grad_accum: int = 4
    resumed_from_step: int | None = None
    skip_ranges: list[list[int]] = field(default_factory=list)


def _missing(name: str) -> Any:
    raise NotImplementedError("idtrain.%s is not implemented (task/interfaces/training.md)" % name)


def init() -> Context:
    return _missing("init")


def data_loader(name: str, seq_len: int, micro_batch: int) -> Any:
    return _missing("data_loader")


def restore(state: dict[str, Any], step: int | None = None) -> int:
    return _missing("restore")


def checkpoint(step: int, state: dict[str, Any]) -> None:
    _missing("checkpoint")


def log(step: int, metrics: dict[str, float]) -> None:
    _missing("log")


def should_stop() -> bool:
    return _missing("should_stop")


def finish() -> None:
    _missing("finish")
