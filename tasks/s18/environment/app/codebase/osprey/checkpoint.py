# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Replicated-engine checkpointing (osprey-ckpt-v1).

Every rank holds identical model and optimizer tensors, so rank 0 alone builds
the checkpoint: it gathers the small rank-local states, copies the tensors,
serializes them and streams one ``state.osck`` to the local ckptd, which also
writes ``manifest.json``. All ranks wait at a barrier until the write returns.
On restore every rank reads the checkpoint chosen by the controller.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import hashlib
import logging
from pathlib import Path
import time

import torch
import torch.distributed as dist

from . import ckpt_v1, control, rankstate
from .ckptd_client import CkptdClient
from .flat import partition

LOG = logging.getLogger("osprey.checkpoint")
READERS = 4


def step_dir(ctx, step: int) -> Path:
    return ctx.job_dir / f"step-{step}"


def full_state(engine) -> dict:
    tensors = {}
    named = list(engine.model.named_parameters())
    for name, parameter in named:
        tensors["model/" + name] = parameter.detach().clone()
    for name, parameter in named:
        state = engine.optimizer.state.get(parameter)
        if not state:
            continue
        tensors[f"optim/{name}/exp_avg"] = state["exp_avg"].detach().clone()
        tensors[f"optim/{name}/exp_avg_sq"] = state["exp_avg_sq"].detach().clone()
        tensors[f"optim/{name}/step"] = torch.as_tensor(state["step"], dtype=torch.float32).clone()
    return tensors


def _meta(engine, step: int, states: list) -> dict:
    ctx = engine.ctx
    groups = engine.optimizer.state_dict()["param_groups"]
    return {"format": "osprey-ckpt-v1-meta", "job_id": ctx.job_id, "attempt_id": ctx.attempt_id,
            "step": step, "world_size": ctx.world_size, "seed": ctx.seed, "max_steps": ctx.max_steps,
            "model": ctx.job["model"],
            "param_groups": [{key: (list(value) if isinstance(value, tuple) else value)
                              for key, value in group.items()} for group in groups],
            "scheduler": {"last_epoch": engine.scheduler.last_epoch,
                          "base_lrs": list(engine.scheduler.base_lrs)},
            "rank_states": states, "created_unix_ms": int(time.time() * 1000)}


def save(engine, step: int) -> None:
    ctx = engine.ctx
    states = [None] * ctx.world_size
    dist.all_gather_object(states, rankstate.capture(engine, step))
    failure = None
    if ctx.rank == 0:
        started = time.monotonic()
        try:
            entries, meta_text, parts = ckpt_v1.encode(full_state(engine), _meta(engine, step, states))
            payload = b"".join(parts)
            begin = {"job_id": ctx.job_id, "attempt_id": ctx.attempt_id, "step": step,
                     "world_size": ctx.world_size, "tensors": entries, "meta": meta_text,
                     "payload_bytes": len(payload)}
            reply = CkptdClient(ctx.ckptd_socket).write_checkpoint(begin, [payload],
                                                                    hashlib.sha256(payload).hexdigest())
            engine.last_save_ms = (time.monotonic() - started) * 1000.0
            control.push_event(ctx, "checkpoint", {"step": step, "path": reply.get("path"),
                                                    "bytes": reply.get("bytes")})
            LOG.info("checkpoint step=%d bytes=%s in %.0f ms", step, reply.get("bytes"), engine.last_save_ms)
        except Exception as error:  # surfaced to every rank below
            failure = f"{type(error).__name__}: {error}"
    verdict = [failure]
    dist.broadcast_object_list(verdict, src=0)
    if verdict[0]:
        raise RuntimeError("checkpoint failed: " + verdict[0])
    dist.barrier()


def read_file(path: Path, readers: int = READERS) -> bytearray:
    size = path.stat().st_size
    buffer = bytearray(size)
    ranges = partition(size, readers)
    # partition() leaves the remainder of an uneven split; read it as a tail range.
    ranges.append((ranges[-1][1], size))

    def work(bounds):
        start, end = bounds
        with path.open("rb") as stream:
            stream.seek(start)
            view = memoryview(buffer)[start:end]
            while len(view):
                count = stream.readinto(view)
                if not count:
                    raise EOFError(f"{path} ended at {start}")
                view = view[count:]

    with ThreadPoolExecutor(max_workers=readers) as pool:
        list(pool.map(work, ranges))
    return buffer


def restore(engine) -> int:
    ctx = engine.ctx
    if ctx.resume_step is None:
        return 0
    step = ctx.resume_step
    path = step_dir(ctx, step) / "state.osck"
    LOG.info("restoring step %d from %s", step, path)
    header, index, payload = ckpt_v1.decode(read_file(path))
    if header["step"] != step:
        raise ckpt_v1.FormatError("checkpoint header names another step")
    tensors = ckpt_v1.tensors(index, payload)
    meta = index["meta"]
    named = list(engine.model.named_parameters())
    with torch.no_grad():
        for name, parameter in named:
            parameter.copy_(tensors["model/" + name])
    state = {"state": {}, "param_groups": engine.optimizer.state_dict()["param_groups"]}
    for position, (name, _parameter) in enumerate(named):
        if f"optim/{name}/exp_avg" in tensors:
            state["state"][position] = {"step": tensors[f"optim/{name}/step"].reshape(()),
                                        "exp_avg": tensors[f"optim/{name}/exp_avg"],
                                        "exp_avg_sq": tensors[f"optim/{name}/exp_avg_sq"]}
    engine.optimizer.load_state_dict(state)
    engine.scheduler.last_epoch = meta["scheduler"]["last_epoch"]
    for group, factor in zip(engine.optimizer.param_groups, engine.scheduler.lr_lambdas):
        group["lr"] = group["initial_lr"] * factor(engine.scheduler.last_epoch)
    rankstate.restore(engine, meta["rank_states"][ctx.rank], step)
    return step + 1
