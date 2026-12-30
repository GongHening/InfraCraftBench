# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Script-facing training contract of the F3-D2 reference platform (task/interfaces/idtrain.pyi).

The worker process owns its checkpoint transactions and writes its own metric rows, events and
checkpoint records into the shared job store, so none of them depends on the runner being alive.
Every one of these writes is made only while the attempt owns the job.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import errno
import functools
import json
import math
import os
from pathlib import Path
import time
from typing import Any, Callable

from trainplat import ckpt, files
from trainplat.registry import Registry
from trainplat.store import Fenced, Store

FENCED_EXIT, FAILED_EXIT, CANCELLED_EXIT = 76, 75, 74
RETRY_WAIT_SECONDS = 61.0   # at least 60 s after the failed write, and well inside 65 s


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


_context: Context | None = None
_spec: dict = {}
_store: Store | None = None
_registry: Registry | None = None
_state: dict | None = None
_next_step = 0          # first step this attempt has still to compute
_step_started: float | None = None
_stop_seen = False


def _owner_only(function):
    """End the process at once when another attempt owns the job. An exception would leave it to the script
    whether this worker goes on."""
    @functools.wraps(function)
    def guarded(*args, **kwargs):
        try:
            return function(*args, **kwargs)
        except Fenced:
            os._exit(FENCED_EXIT)
    return guarded


@_owner_only
def init() -> Context:
    global _context, _spec, _store, _registry
    _spec = json.loads(Path(os.environ["IDTRAIN_JOB_SPEC"]).read_text())
    _context = Context(job_id=os.environ["IDTRAIN_JOB_ID"], attempt_id=os.environ["IDTRAIN_ATTEMPT_ID"],
                       seed=_spec["seed"], max_steps=_spec["max_steps"])
    _store = Store()
    _store.owner(_context.job_id, _context.attempt_id)
    _registry = Registry(_store, _context.job_id, _context.attempt_id, _spec["checkpoint"]["keep_last"])
    return _context


def data_loader(name: str, seq_len: int, micro_batch: int) -> Any:
    if (name, seq_len, micro_batch) != ("corpus-v1", 128, 4):
        raise ValueError("F3-D2 serves corpus-v1 with sequences of 128 tokens in micro-batches of 4")
    from corpus import Corpus
    from sampling import CanonicalLoader
    # train.py has verified the corpus files of this process already.
    return CanonicalLoader(Corpus("/datasets/corpus-v1", verify=False), _context.seed, micro_batch)


@_owner_only
def restore(state: dict[str, Any], step: int | None = None) -> int:
    """Load the newest intact checkpoint, or the one of the given step, and return the next step to compute.

    An explicit step that is not committed is a LookupError, one that is damaged a ValueError. The checkpoints
    after an explicit step are given up once it has been read, since the job computes them again.
    """
    global _state, _next_step
    _state = state
    job_id, attempt_id = _context.job_id, _context.attempt_id
    source = _registry.recover()
    if step is not None:
        if step not in ckpt.committed_steps(job_id):
            raise LookupError(f"checkpoint {step} is not committed")
        if not _registry.admit(step):
            raise ValueError(f"checkpoint {step} is damaged")
        source = step
    if source is None:
        _next_step = 0
    else:
        from state import read_snapshot, restore_snapshot
        _next_step = restore_snapshot(state, *read_snapshot(ckpt.directory(job_id, source)))
        if _next_step != source + 1:
            raise ValueError(f"checkpoint {source} holds the state before step {_next_step}")
    _context.resumed_from_step = source
    if step is not None:
        _registry.rewind(step)
    _registry.retain()                                   # a kill may have interrupted the last cleanup
    if _store.job(job_id)["attempts"] > 1:
        _store.record_recovery(job_id, attempt_id, source, _next_step)
    return _next_step


def _persist(step: int, write: Callable[[], Any]) -> Any:
    """Write training state under the job's disk-full policy. Training stands still until this returns."""
    job_id, attempt_id, policy = _context.job_id, _context.attempt_id, _spec["on_checkpoint_error"]
    while True:
        _store.owner(job_id, attempt_id)
        try:
            return write()
        except OSError as error:
            if error.errno != errno.ENOSPC:
                raise
        failed_at = time.monotonic()
        _store.record_failed_write(job_id, attempt_id, step, policy)
        if policy == "fail":
            os._exit(FAILED_EXIT)                        # the job is FAILED since that record
        while time.monotonic() - failed_at < RETRY_WAIT_SECONDS:
            time.sleep(0.5)
            if _store.owner(job_id, attempt_id)["cancel_requested"]:
                os._exit(CANCELLED_EXIT)


@_owner_only
def checkpoint(step: int, state: dict[str, Any]) -> None:
    if (step + 1) % _spec["checkpoint"]["interval_steps"] != 0 and step != _context.max_steps - 1:
        return
    from safetensors.torch import save
    from state import canonical_json, capture
    model, optimizer, extra = capture(state, step)       # an independent snapshot; later steps cannot change it
    payloads = {"model.safetensors": save(model), "optim.safetensors": save(optimizer),
                "extra.json": canonical_json(extra)}
    digest = _persist(step, lambda: ckpt.publish(_context.job_id, _context.attempt_id, step, payloads))
    _registry.commit(step, digest)


@_owner_only
def log(step: int, metrics: dict[str, float]) -> None:
    global _next_step
    if not all(math.isfinite(value) for value in metrics.values()):
        raise ValueError(f"step {step} has a metric that is not finite")
    seconds = None if _step_started is None else time.monotonic() - _step_started
    _store.log_step(_context.job_id, _context.attempt_id, step, metrics, seconds)
    _next_step = step + 1


@_owner_only
def should_stop() -> bool:
    global _step_started, _stop_seen
    if _store.owner(_context.job_id, _context.attempt_id)["cancel_requested"]:
        _stop_seen = True
    _step_started = time.monotonic()
    return _stop_seen


@_owner_only
def finish() -> None:
    if _stop_seen or _state is None or _next_step != _context.max_steps:
        return   # cancellation or an incomplete run: the runner decides the terminal state
    from safetensors.torch import save
    payload = save({name: tensor.detach().cpu().contiguous() for name, tensor in _state["model"].state_dict().items()})
    target = ckpt.job_dir(_context.job_id) / "final.safetensors"
    _persist(_context.max_steps - 1, lambda: files.replace(target, payload))
    _store.record_final(_context.job_id, _context.attempt_id)
