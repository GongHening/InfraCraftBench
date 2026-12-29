# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Public Python API of the participant-owned trainkit package (normative signatures).
from dataclasses import dataclass
from typing import Any


@dataclass
class Context:
    job_name: str
    attempt_id: str
    rank: int
    world_size: int
    grad_accum: int
    seed: int
    max_steps: int
    resumed_from_step: int | None


def init(job: dict[str, Any]) -> Context: ...
def restore(state: dict[str, Any]) -> int: ...
def checkpoint(step: int, state: dict[str, Any]) -> None: ...
def finish(state: dict[str, Any]) -> None: ...
