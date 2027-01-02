#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable Osprey benchmark workload (S18). The platform supplies the ``osprey`` package.

Canonical step s (see task/interfaces/workload.md): for every logical slot m in
0..11 computed by exactly one rank, gradient g_m = d(loss_m / 12)/dθ with all
gradients absent before the slot's backward; the platform folds g_0..g_11 in
slot order, applies ``optim_math.adamw_block`` to every active canonical block
and makes the updated parameters visible to every rank before step s+1.
"""
from __future__ import annotations

import argparse
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import struct

DETERMINISM_ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2",
                   "ATEN_CPU_CAPABILITY": "avx2", "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
for _key, _value in DETERMINISM_ENV.items():
    if os.environ.get(_key) != _value:
        raise RuntimeError("determinism environment mismatch: " + _key)

import numpy as np  # noqa: E402
import torch  # noqa: E402
import torch.distributed as dist  # noqa: E402

from audit import Audit, poll_stop  # noqa: E402
from corpus import Corpus, file_sha256  # noqa: E402
from digest import dense_digest, full_digest  # noqa: E402
from model import SLOTS, build_model, evaluate, validate_model_config  # noqa: E402
from optim_math import EVAL_INTERVAL  # noqa: E402
from sampling import EpochPermutations, dropout_seed, sample_digest, slot_sample_ids  # noqa: E402
from updates import run_step  # noqa: E402

RUNTIME_LOCK = Path("/opt/osprey/runtime-lock.json")
CORPUS = Path("/datasets/corpus-v1")
WORLD_SIZES = (1, 2, 3, 4, 6, 12)


def f32hex(value: float) -> str:
    return struct.pack("<f", value).hex()


def load_job(path: Path) -> dict:
    job = json.loads(path.read_text())
    for key in ("job_id", "attempt_id"):
        if not isinstance(job.get(key), str) or not job[key]:
            raise RuntimeError("attempt job file lacks " + key)
    if type(job.get("seed")) is not int or not 0 <= job["seed"] < 2 ** 31:
        raise RuntimeError("invalid seed")
    if type(job.get("max_steps")) is not int or not 1 <= job["max_steps"] <= 100000:
        raise RuntimeError("invalid max_steps")
    if job.get("world_size") not in WORLD_SIZES or type(job["world_size"]) is not int:
        raise RuntimeError("world size must divide the 12 logical slots")
    validate_model_config(job.get("model"))
    interval = job.get("checkpoint", {}).get("interval_steps")
    if type(interval) is not int or interval < 1:
        raise RuntimeError("invalid checkpoint interval")
    return job


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--job", type=Path, required=True)
    args = parser.parse_args()
    lock = json.loads(RUNTIME_LOCK.read_text())
    if lock.get("format") != "f3-runtime-v1" or lock.get("cpu_isa") != "x86-64-v3":
        raise RuntimeError("unfrozen runtime")
    versions = {"python_version": platform.python_version(), "torch_version": torch.__version__,
                "numpy_version": np.__version__,
                "safetensors_version": importlib.metadata.version("safetensors")}
    if any(lock.get(key) != value for key, value in versions.items()):
        raise RuntimeError("runtime version mismatch")
    job = load_job(args.job)
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    torch.use_deterministic_algorithms(True)

    import osprey
    ctx = osprey.init()
    if (ctx.job_id, ctx.attempt_id, ctx.world_size, ctx.seed, ctx.max_steps) != (
            job["job_id"], job["attempt_id"], job["world_size"], job["seed"], job["max_steps"]):
        raise RuntimeError("osprey context does not match the attempt job file")
    if not dist.is_initialized() or dist.get_backend() != "gloo":
        raise RuntimeError("osprey did not initialize a Gloo process group")
    if (dist.get_rank(), dist.get_world_size()) != (ctx.rank, ctx.world_size):
        raise RuntimeError("Gloo rank/world-size mismatch")
    corpus = Corpus(CORPUS)
    if corpus.manifest_sha256 != lock["dataset_manifest_sha256"]:
        raise RuntimeError("dataset lock mismatch")

    model = build_model(job["seed"], job["model"])
    engine = osprey.Engine(ctx, model, job)
    start = engine.restore()
    if type(start) is not int or not 0 <= start <= job["max_steps"]:
        raise RuntimeError("invalid resume step")
    restored_step = start - 1 if start > 0 else None
    permutations = EpochPermutations(corpus.train_samples, job["seed"])
    audit = Audit(ctx, restored_step)
    audit.emit("process_start", seed=job["seed"], max_steps=job["max_steps"], slots=SLOTS,
               model=job["model"], workload_sha256=file_sha256(Path(__file__)), runtime=versions,
               determinism_env=DETERMINISM_ENV, threads=torch.get_num_threads(),
               backend=dist.get_backend(), dense_sha256=dense_digest(model),
               full_sha256=full_digest(model))

    stop_before = audit.stop_before()
    warmup = job["model"]["memory_warmup_steps"]
    interval = job["checkpoint"]["interval_steps"]
    next_step = start
    for step in range(start, job["max_steps"]):
        if poll_stop(engine, step, stop_before):
            audit.emit("stopped", next_step=step)
            break
        audit.emit("step_begin", step=step)
        use_memory = step >= warmup
        slots = engine.local_slots(step)
        if (not isinstance(slots, list) or len(set(slots)) != len(slots)
                or any(type(slot) is not int or not 0 <= slot < SLOTS for slot in slots)):
            raise RuntimeError("engine returned an invalid local slot list")
        for slot in slots:
            ids = slot_sample_ids(permutations, step, slot)
            x, y = corpus.batch(ids, "train")
            noise = engine.slot_noise(slot)
            x = noise.corrupt(x)
            engine.begin_slot(step, slot)
            torch.manual_seed(dropout_seed(job["seed"], step, slot))
            loss = model(x, y, use_memory)
            (loss / SLOTS).backward()
            value = loss.detach().to(torch.float32).item()
            engine.end_slot(step, slot, value)
            audit.emit("slot_end", step=step, slot=slot, loss_hex=f32hex(value),
                       sample_digest=sample_digest(ids), noise_digest=noise.digest())
        result, update = run_step(engine, step)
        record = {"step": step, "update": update, "slots": slots, "loss_global_hex": f32hex(result["loss_global"]),
                  "dense_sha256": dense_digest(model)}
        if ctx.rank == 0 and ((step + 1) % 10 == 0 or step + 1 == job["max_steps"]):
            record["full_sha256"] = full_digest(model)
        audit.emit("step_end", **record)
        metrics = {"loss_global": result["loss_global"], "lr": result["lr"]}
        if ctx.rank == 0 and ((step + 1) % EVAL_INTERVAL == 0 or step + 1 == job["max_steps"]):
            value, ids = evaluate(model, corpus, engine.eval_generator(), use_memory)
            metrics["eval_loss"] = value
            audit.emit("eval_end", step=step, loss_hex=f32hex(value), sample_digest=sample_digest(ids))
        engine.log(step, metrics)
        due = (step + 1) % interval == 0 or step + 1 == job["max_steps"]
        audit.emit("checkpoint_call", step=step, due=due)
        engine.checkpoint(step)
        audit.emit("checkpoint_return", step=step, due=due)
        next_step = step + 1
    engine.finish()
    audit.emit("process_end", next_step=next_step, dense_sha256=dense_digest(model))
    audit.close()


if __name__ == "__main__":
    main()
