# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Interface of the participant-implemented `rlrt` module imported by the immutable scripts.
from dataclasses import dataclass
from typing import Literal, Optional, Union

import torch

from state import TrainerState  # codebase/workload/state.py


@dataclass(frozen=True)
class TrainerContext:
    job_id: str            # platform job id, ^[a-z][a-z0-9-]{2,62}$
    attempt_id: str        # unique per trainer process start, ^[A-Za-z0-9_-]{1,96}$
    seed: int              # job seed, 0..2**63-1
    initial_version: int   # job initial_version
    total_updates: int     # job total_updates
    max_staleness: int     # job max_staleness.versions


@dataclass(frozen=True)
class RolloutContext:
    worker_id: str         # stable per rollout slot, ^[A-Za-z0-9_-]{1,96}$
    node: str              # kind worker node name


@dataclass(frozen=True)
class GroupTask:
    job_id: str
    seed: int
    position: int          # prompt-stream position
    prompt_id: int         # PromptStream(seed, prompt_count).prompt_at(position)
    version: int           # published policy version to generate with
    sample_keys: tuple     # 8 ints: sampler.sample_key(seed, prompt_id, version, i), i = 0..7
    kind: Literal["group"] = "group"


@dataclass(frozen=True)
class ProbeTask:
    job_id: str
    seed: int
    request_id: str        # ^[A-Za-z0-9_-]{1,96}$
    prompt_id: int
    version: int
    sample_index: int
    sample_key: int        # sampler.sample_key(seed, prompt_id, version, sample_index)
    kind: Literal["probe"] = "probe"


# Trainer side (one process per job attempt, on the trainer node).
def trainer_context() -> TrainerContext: ...
def restore(state: TrainerState) -> int: ...                       # updates already applied; loads that state
def next_batch(update: int) -> list[bytes]: ...                     # exactly 4 canonical group records
def commit_update(update: int, version: int, state: TrainerState) -> None: ...
def should_stop() -> bool: ...
def finish(state: TrainerState) -> None: ...

# Rollout side (one process per rollout slot).
def rollout_context() -> RolloutContext: ...
def next_task() -> Optional[Union[GroupTask, ProbeTask]]: ...      # None ends the process cleanly
def load_policy(job_id: str, version: int) -> dict[str, torch.Tensor]: ...
def reward(task: GroupTask, sample_index: int, completion_tokens: list[int], key: str) -> bytes: ...
def submit_group(task: GroupTask, record: bytes) -> None: ...
def complete_probe(task: ProbeTask, response: bytes) -> None: ...
