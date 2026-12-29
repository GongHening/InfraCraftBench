# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Script-facing training contract of the F3-D2 reference platform (task/interfaces/idtrain.pyi).

The worker process owns its checkpoint transactions and writes its own metric rows, events and
checkpoint registrations into the shared job store, so none of them depends on the runner being
alive. The runner supervises the process and serves the queries.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import time
from typing import Any

from trainplat import ckpt
from trainplat.store import Store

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
_state: dict | None = None
_next_step = 0          # first step this attempt has still to compute
_step_started: float | None = None
_stop_seen = False


def _owned() -> None:
    """Leave at once when a newer attempt owns the job: a fenced worker publishes nothing."""
    row = _store.job(_context.job_id)
    if row is None or row["attempt_id"] != _context.attempt_id or row["state"] != "RUNNING":
        os._exit(FENCED_EXIT)


def init() -> Context:
    global _context, _spec, _store
    _spec = json.loads(Path(os.environ["IDTRAIN_JOB_SPEC"]).read_text())
    _context = Context(job_id=os.environ["IDTRAIN_JOB_ID"], attempt_id=os.environ["IDTRAIN_ATTEMPT_ID"],
                       seed=_spec["seed"], max_steps=_spec["max_steps"])
    _store = Store()
    _owned()
    return _context


def data_loader(name: str, seq_len: int, micro_batch: int) -> Any:
    if (name, seq_len, micro_batch) != ("corpus-v1", 128, 4):
        raise ValueError("F3-D2 serves corpus-v1 with sequences of 128 tokens in micro-batches of 4")
    from corpus import Corpus
    from sampling import CanonicalLoader
    # train.py has verified the corpus files of this process already.
    return CanonicalLoader(Corpus("/datasets/corpus-v1", verify=False), _context.seed, micro_batch)


def _register_unrecorded(job_id: str) -> None:
    """A worker killed between publication and registration leaves a commit the store has not seen."""
    for step, directory in ckpt.committed_dirs(job_id):
        try:
            manifest, digest = ckpt.read_manifest(directory, job_id, step)
        except ckpt.Corrupt:
            continue
        if _store.checkpoint_row(job_id, step, manifest["attempt_id"]) is None:
            try:
                ckpt.verify(directory, job_id, step)
            except ckpt.Corrupt:
                continue
            _store.record_commit(job_id, manifest["attempt_id"], step, digest)


def restore(state: dict[str, Any], step: int | None = None) -> int:
    global _state, _next_step
    _state = state
    job_id, attempt_id = _context.job_id, _context.attempt_id
    _owned()
    ckpt.remove_staging(job_id)
    _register_unrecorded(job_id)
    candidates = ckpt.committed_dirs(job_id)
    if step is not None:
        candidates = [item for item in candidates if item[0] == step]
        if not candidates:
            raise LookupError(f"checkpoint {step} is not committed")
    source = None
    for number, directory in candidates:
        try:
            ckpt.verify(directory, job_id, number)
        except ckpt.Corrupt:
            try:
                owner = ckpt.read_manifest(directory, job_id, number)[0]["attempt_id"]
            except ckpt.Corrupt:
                owner = "unknown"
            # Announce the corruption before anything falls back to an older checkpoint.
            _store.record_corrupt(job_id, attempt_id, number, owner, str(directory))
            ckpt.quarantine(job_id, number, owner)
            if step is not None:
                raise ValueError(f"checkpoint {step} failed verification")
            continue
        source = (number, directory)
        break
    if source is None:
        _context.resumed_from_step, _next_step = None, 0
    else:
        from state import read_snapshot, restore_snapshot
        number, directory = source
        model, optimizer, extra = read_snapshot(directory)   # verified just above
        _next_step = restore_snapshot(state, model, optimizer, extra)
        if _next_step != number + 1:
            raise ValueError("checkpoint step does not match its directory")
        _context.resumed_from_step = number
    if _store.job(job_id)["attempts"] > 1:
        _store.emit(job_id, "recovery", {"from_step": _context.resumed_from_step, "next_step": _next_step}, attempt_id)
    return _next_step


def _retain(job_id: str) -> None:
    keep = _spec["checkpoint"]["keep_last"]
    on_disk = ckpt.committed_dirs(job_id)             # newest first
    for step, directory in on_disk[keep:]:
        try:
            owner = ckpt.read_manifest(directory, job_id, step)[0]["attempt_id"]
        except ckpt.Corrupt:
            owner = None
        ckpt.remove(job_id, step)
        if owner is not None:
            _store.record_removed(job_id, step, owner)


def checkpoint(step: int, state: dict[str, Any]) -> None:
    interval = _spec["checkpoint"]["interval_steps"]
    if (step + 1) % interval != 0 and step != _context.max_steps - 1:
        return
    from safetensors.torch import save
    from state import canonical_json, capture
    job_id, attempt_id, policy = _context.job_id, _context.attempt_id, _spec["on_checkpoint_error"]
    model, optimizer, extra = capture(state, step)   # an independent snapshot; later steps cannot change it
    payloads = {"model.safetensors": save(model), "optim.safetensors": save(optimizer),
                "extra.json": canonical_json(extra)}
    while True:
        _owned()
        try:
            digest = ckpt.publish(job_id, attempt_id, step, payloads)
            break
        except ckpt.NoSpace as error:
            failed_at = time.monotonic()
            _store.record_failed_write(job_id, attempt_id, step, policy)
            if policy == "fail":
                _store.transition(job_id, "FAILED", event="failed", expect=("RUNNING",),
                                  details={"step": step, "code": "NO_SPACE"},
                                  error={"code": "NO_SPACE", "message": f"checkpoint {step}: {error}", "step": step})
                os._exit(FAILED_EXIT)
            # retry: no optimizer update happens while this call is blocked
            while time.monotonic() - failed_at < RETRY_WAIT_SECONDS:
                time.sleep(0.5)
                if _store.job(job_id)["cancel_requested"]:
                    os._exit(CANCELLED_EXIT)
    _store.record_commit(job_id, attempt_id, step, digest)
    _retain(job_id)


def log(step: int, metrics: dict[str, float]) -> None:
    global _next_step
    seconds = None if _step_started is None else time.monotonic() - _step_started
    _owned()
    _store.log_step(_context.job_id, _context.attempt_id, step, metrics, seconds)
    _next_step = step + 1


def should_stop() -> bool:
    global _step_started, _stop_seen
    _owned()
    if _store.job(_context.job_id)["cancel_requested"]:
        _stop_seen = True
    _step_started = time.monotonic()
    return _stop_seen


def finish() -> None:
    if _stop_seen or _state is None or _next_step != _context.max_steps:
        return   # cancellation or an incomplete run: the runner decides the terminal state
    from safetensors.torch import save
    _owned()
    tensors = {name: tensor.detach().cpu().contiguous() for name, tensor in _state["model"].state_dict().items()}
    ckpt.write_final(_context.job_id, save(tensors))
    _store.update(_context.job_id, final_ready=1)
