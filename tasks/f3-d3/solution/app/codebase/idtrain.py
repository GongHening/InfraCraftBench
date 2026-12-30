# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Script-facing training contract of the F3-D3 reference platform (task/interfaces/idtrain.md).

Every rank of a cohort makes the same calls in the same order. Rank zero writes what the job leaves on the
shared volume. The controller keeps all records, and accepts nothing from a rank whose attempt has been replaced.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
import errno
import json
import math
import os
from pathlib import Path
import time
from typing import Any, Callable

from trainplat import ckpt, files
from trainplat.participant import Participant

COLLECTIVE_SECONDS = 10     # without an answer from its peers before a rank gives up
RETRY_WAIT_SECONDS = 61.0   # at least 60 s after the failed write, and well inside 65 s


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
    skip_ranges: list[list[int]] = field(default_factory=list)


_context: Context | None = None
_spec: dict = {}
_participant: Participant | None = None
_state: dict | None = None
_next_step = 0          # first step this attempt has still to compute
_step_started = 0.0


def init() -> Context:
    global _context, _spec, _participant
    from torch import distributed
    _participant = Participant()
    _spec = json.loads(Path(os.environ["IDTRAIN_JOB_SPEC"]).read_text())
    rank, world_size = _participant.rank, _participant.world_size
    _context = Context(job_id=os.environ["IDTRAIN_JOB_ID"], attempt_id=_participant.attempt_id, seed=_spec["seed"],
                       max_steps=_spec["max_steps"], rank=rank, world_size=world_size, grad_accum=8 // world_size)
    # A slot may be late, and the network between the workers down. The controller limits how long all of this
    # takes. The time limit of the process group is for ranks that have found each other.
    _participant.reach_peers()
    _participant.meet("start")
    distributed.init_process_group("gloo", init_method=os.environ["IDTRAIN_RENDEZVOUS"], rank=rank,
                                   world_size=world_size, timeout=timedelta(seconds=COLLECTIVE_SECONDS))
    _participant.meet("joined")
    return _context


def data_loader(name: str, seq_len: int, micro_batch: int) -> Any:
    if (name, seq_len, micro_batch) != ("corpus-v1", 128, 4):
        raise ValueError("F3-D3 serves corpus-v1 with sequences of 128 tokens in micro-batches of 4")
    from corpus import Corpus
    from sampling import CanonicalLoader
    # train.py has verified the corpus files of this process already.
    return CanonicalLoader(Corpus("/datasets/corpus-v1", verify=False), _context.seed, micro_batch,
                           _context.rank, _context.world_size)


def restore(state: dict[str, Any], step: int | None = None) -> int:
    """Load the newest intact checkpoint, or the one of the given step, and return the next step to compute.

    The controller chooses once for all ranks. Each of them verifies what it reads before it deserializes it.
    """
    global _state, _next_step
    if step is not None and type(step) is not int:
        raise TypeError("a checkpoint step must be an integer")
    source = _participant.call("source", step=step)["step"]
    if step is not None and source != step:
        raise LookupError(f"there is no intact checkpoint of step {step}")
    next_step = 0
    if source is not None:
        from state import read_snapshot, restore_snapshot
        ckpt.verify(_context.job_id, source, _context.world_size)
        next_step = restore_snapshot(state, *read_snapshot(ckpt.directory(_context.job_id, source)))
        if next_step != source + 1:
            raise ValueError(f"checkpoint {source} holds the state before step {next_step}")
    _state, _next_step = state, next_step
    _context.resumed_from_step = source
    _participant.meet("loaded")                          # no rank waits in a collective for one that still reads
    return next_step


def _gather(model: dict, optimizer: dict, extra: dict) -> dict:
    """The state of the whole cohort on every rank: the records of all ranks, and proof that their tensors agree.

    The tensors themselves stay where they are. Every rank has the same ones, and rank zero writes its own."""
    import torch
    from torch import distributed
    from state import canonical_json, tensor_digest
    own = canonical_json({"model": tensor_digest(model), "optimizer": tensor_digest(optimizer), "extra": extra})
    length = torch.tensor([len(own)], dtype=torch.int64)
    lengths = [torch.empty_like(length) for _ in range(_context.world_size)]
    distributed.all_gather(lengths, length)
    padded = torch.frombuffer(bytearray(own.ljust(int(max(lengths)))), dtype=torch.uint8)
    buffers = [torch.empty_like(padded) for _ in lengths]
    distributed.all_gather(buffers, padded)
    records = [json.loads(buffer.numpy().tobytes()) for buffer in buffers]     # padded with spaces
    for rank, record in enumerate(records):
        found = record["extra"]
        if ((record["model"], record["optimizer"]) != (records[0]["model"], records[0]["optimizer"])
                or (found["rank"], found["world_size"], found["completed_step"])
                != (rank, _context.world_size, extra["completed_step"])):
            raise ValueError(f"rank {rank} does not hold the state of step {extra['completed_step']}")
    return {"format": "f3-distributed-state-v2", "world_size": _context.world_size,
            "completed_step": extra["completed_step"], "next_step": extra["next_step"],
            "rank_states": [record["extra"] for record in records]}


def _persist(step: int, write: Callable[[], Any]) -> Any:
    """Write training state under the job's disk-full policy. The whole cohort stands still until this returns."""
    while True:
        try:
            return write()
        except OSError as error:
            if error.errno != errno.ENOSPC:
                raise
            failed_at = time.monotonic()
            _participant.call("no_space", step=step)
            if _spec["on_checkpoint_error"] == "fail":
                raise                                    # the job is going to be FAILED since that call
        time.sleep(max(0.0, failed_at + RETRY_WAIT_SECONDS - time.monotonic()))


def checkpoint(step: int, state: dict[str, Any]) -> None:
    if (step + 1) % _spec["checkpoint"]["interval_steps"] != 0 and step != _context.max_steps - 1:
        return
    from state import canonical_json, capture
    model, optimizer, extra = capture(state, step)       # an independent snapshot; later steps cannot change it
    combined = _gather(model, optimizer, extra)
    if _context.rank == 0:
        from safetensors.torch import save
        payloads = {"model.safetensors": save(model), "optim.safetensors": save(optimizer),
                    "extra.json": canonical_json(combined)}
        digest = _persist(step, lambda: ckpt.publish(_context.job_id, _context.attempt_id, step, _context.world_size,
                                                     payloads, _participant.permit))
        _participant.call("commit", step=step, manifest_sha256=digest)
    _participant.meet(f"checkpoint {step}")


def log(step: int, metrics: dict[str, float]) -> None:
    global _next_step
    seconds = time.monotonic() - _step_started
    if not all(math.isfinite(value) for value in metrics.values()):
        message = f"step {step} has a metric that is not finite"
        _participant.call("fail", message=message)
        raise FloatingPointError(message)
    _participant.call("report", step=step, metrics=metrics, seconds=seconds)
    _next_step = step + 1


def should_stop() -> bool:
    """Never true: the ranks of a cancelled job are ended by their agents, at once and wherever they are."""
    global _step_started
    _step_started = time.monotonic()
    return False


def finish() -> None:
    if _state is None or _next_step != _context.max_steps:
        return                                           # an incomplete run: it is for the controller to judge
    from torch import distributed
    if _context.rank == 0:
        from safetensors.torch import save
        payload = save({name: tensor.detach().cpu().contiguous()
                        for name, tensor in _state["model"].state_dict().items()})
        target = ckpt.job_dir(_context.job_id) / "final.safetensors"
        _persist(_context.max_steps - 1, lambda: files.replace(target, payload))
        _participant.call("final")
    _participant.meet("finished")
    distributed.destroy_process_group()
