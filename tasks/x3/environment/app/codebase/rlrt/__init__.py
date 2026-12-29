# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Participant runtime library imported by the immutable workload scripts. NOT IMPLEMENTED.

The rollout and trainer scripts in codebase/workload/ call these functions; the
platform behind them (controller, buffer, weight publication, reward client,
checkpoints) is the task. The contract is task/interfaces/rlrt.md and rlrt.pyi.
The data classes below are the shapes the immutable scripts read; every
function raises NotImplementedError until the platform implements it.
"""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class TrainerContext:
    job_id: str
    attempt_id: str
    seed: int
    initial_version: int
    total_updates: int
    max_staleness: int


@dataclass(frozen=True)
class RolloutContext:
    worker_id: str
    node: str


@dataclass(frozen=True)
class GroupTask:
    job_id: str
    seed: int
    position: int
    prompt_id: int
    version: int
    sample_keys: tuple
    kind: str = field(default="group")


@dataclass(frozen=True)
class ProbeTask:
    job_id: str
    seed: int
    request_id: str
    prompt_id: int
    version: int
    sample_index: int
    sample_key: int
    kind: str = field(default="probe")


def _missing(name):
    raise NotImplementedError("rlrt.%s belongs to the unimplemented X3 platform; see task/interfaces/rlrt.md" % name)


def trainer_context() -> TrainerContext:
    _missing("trainer_context")


def restore(state) -> int:
    _missing("restore")


def next_batch(update: int) -> list:
    _missing("next_batch")


def commit_update(update: int, version: int, state) -> None:
    _missing("commit_update")


def should_stop() -> bool:
    _missing("should_stop")


def finish(state) -> None:
    _missing("finish")


def rollout_context() -> RolloutContext:
    _missing("rollout_context")


def next_task():
    _missing("next_task")


def load_policy(job_id: str, version: int) -> dict:
    _missing("load_policy")


def reward(task: GroupTask, sample_index: int, completion_tokens: list, key: str) -> bytes:
    _missing("reward")


def submit_group(task: GroupTask, record: bytes) -> None:
    _missing("submit_group")


def complete_probe(task: ProbeTask, response: bytes) -> None:
    _missing("complete_probe")
