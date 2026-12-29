# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Juniper v0 training integration: synchronous whole-checkpoint transport.

This is functioning legacy code, not a reference solution. Rank zero gathers
small rank metadata, copies the whole state and waits for every durable PUT;
other ranks wait at a barrier. Directory discovery predates commit manifests.
"""
from dataclasses import dataclass, field
from datetime import timedelta
import hashlib
import json
import os
from pathlib import Path
import time
import urllib.request

import torch
import torch.distributed as dist
from safetensors.torch import save
from corpus import Corpus
from sampling import CanonicalLoader
from state import capture, canonical_json, read_snapshot, restore_snapshot
from io_client import put_bytes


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


_ctx = _job = _loader = _live = None


def _root():
    return Path(os.environ.get("IDD_CKPT_ROOT", "/shared/ckpt")) / _ctx.job_id


def init():
    global _ctx, _job
    _job = json.loads(Path(os.environ["IDTRAIN_JOB_SPEC"]).read_text())
    rank, world = int(os.environ["IDTRAIN_RANK"]), int(os.environ["IDTRAIN_WORLD_SIZE"])
    resume = os.environ.get("IDTRAIN_RESUME_STEP", "")
    _ctx = Context(os.environ["IDTRAIN_JOB_ID"], os.environ["IDTRAIN_ATTEMPT_ID"],
                   _job["seed"], _job["max_steps"], rank, world, 8 // world,
                   int(resume) if resume else None)
    dist.init_process_group("gloo", init_method=os.environ["IDTRAIN_RENDEZVOUS"],
                            rank=rank, world_size=world, timeout=timedelta(seconds=60))
    return _ctx


def data_loader(name, seq_len, micro_batch):
    global _loader
    if (name, seq_len, micro_batch) != ("corpus-v1", 128, 4):
        raise ValueError("unsupported loader")
    _loader = CanonicalLoader(Corpus("/datasets/corpus-v1"), _ctx.seed,
                              rank=_ctx.rank, world_size=_ctx.world_size)
    return _loader


def restore(state, step=None):
    global _live
    _live = state
    selected = _ctx.resumed_from_step if step is None else step
    if selected is None:
        return 0
    directory = _root() / str(selected)
    # Old launchers already chose a directory. They did not pass a manifest or
    # checksum decision; this still trusts their choice, including partial data.
    model, optimizer, extra = read_snapshot(directory)
    with (directory / "padding.bin").open("rb") as source:
        target = memoryview(state["pad"].numpy())
        for offset in range(0, len(target), 1024 * 1024):
            data = source.read(min(1024 * 1024, len(target) - offset))
            target[offset:offset + len(data)] = data
    return restore_snapshot(state, model, optimizer, extra)


def _put(path, value):
    attempts = 3 if _job["on_checkpoint_error"] == "retry" else 1
    for attempt in range(attempts):
        try:
            put_bytes(path, value)
            return
        except OSError:
            if attempt + 1 == attempts:
                raise
            time.sleep(1)


def checkpoint(step, state):
    global _live
    _live = state
    if (step + 1) % _job["checkpoint"]["interval_steps"] and step + 1 != _ctx.max_steps:
        return
    model, optimizer, extra = capture(state, step)
    extras = [None] * _ctx.world_size
    dist.all_gather_object(extras, extra)
    if _ctx.rank == 0:
        distributed = {"format": "f3-distributed-state-v2", "world_size": _ctx.world_size,
                       "completed_step": step, "next_step": step + 1, "rank_states": extras}
        prefix = f"{_ctx.job_id}/{step}/"
        files = []
        # This is the synchronous full-state path implicated by the incident.
        for name, data in (("model.safetensors", save(model)),
                           ("optim.safetensors", save(optimizer)),
                           ("extra.json", canonical_json(distributed)),
                           ("padding.bin", memoryview(state["pad"].numpy()))):
            _put(prefix + name, data)
            files.append({"path": name, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()})
        manifest = {"format": "s3-legacy-whole-v0", "job_id": _ctx.job_id,
                    "attempt_id": _ctx.attempt_id, "step": step,
                    "world_size": _ctx.world_size, "files": files}
        _put(prefix + "manifest.json", canonical_json(manifest))
    dist.barrier()


def log(step, metrics):
    if _ctx.rank == 0:
        payload = canonical_json({"step": step, "metrics": metrics})
        request = urllib.request.Request(os.environ["TRAIN_API_URL"] + f"/internal/jobs/{_ctx.job_id}/metrics",
                                         data=payload, headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=10) as response:
            response.read()


def should_stop():
    return Path(os.environ.get("IDD_DATA_DIR", "/data"), "stop-training").exists()


def finish():
    if _ctx.rank == 0 and _live is not None:
        tensors = {name: value.detach().cpu().contiguous() for name, value in _live["model"].state_dict().items()}
        _put(f"{_ctx.job_id}/final.safetensors", save(tensors))
    dist.barrier()
    dist.destroy_process_group()
