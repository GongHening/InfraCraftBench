"""Evaluator-owned no-checkpoint timing baseline, mounted as idtrain.py only in
isolated paired baseline jobs. It runs the same immutable padded training script.
It neither imports participant code nor supplies S3's fault-reference platform.
"""
from dataclasses import dataclass, field
from datetime import timedelta
import json
import os
from pathlib import Path
import torch.distributed as dist
from corpus import Corpus
from sampling import CanonicalLoader

@dataclass
class Context:
    job_id: str
    attempt_id: str
    seed: int
    max_steps: int
    rank: int
    world_size: int
    grad_accum: int
    resumed_from_step: int | None = None
    skip_ranges: list = field(default_factory=list)

context = None

def init():
    global context
    job = json.loads(Path(os.environ["IDTRAIN_JOB_SPEC"]).read_text())
    context = Context(os.environ["IDTRAIN_JOB_ID"], os.environ["IDTRAIN_ATTEMPT_ID"], job["seed"], job["max_steps"], int(os.environ["IDTRAIN_RANK"]), 4, 2)
    dist.init_process_group("gloo", init_method=os.environ["IDTRAIN_RENDEZVOUS"], rank=context.rank, world_size=4, timeout=timedelta(seconds=60))
    return context

def data_loader(name, seq_len, micro_batch):
    if (name, seq_len, micro_batch) != ("corpus-v1",128,4):
        raise ValueError("baseline loader configuration")
    return CanonicalLoader(Corpus("/datasets/corpus-v1"), context.seed, rank=context.rank, world_size=4)

def restore(state, step=None):
    if step is not None:
        raise ValueError("baseline never restores")
    return 0

def checkpoint(step, state):
    pass  # Measurement control only, never a participant success implementation.

def log(step, metrics):
    pass

def should_stop():
    return False

def finish():
    dist.barrier()
    dist.destroy_process_group()
