#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable S20 trainer: tiny GPT over Gloo fed by the participant's Wren loader.

The evaluator mounts this file read-only at /opt/idd/train/train.py and verifies
its hash. It imports the participant packages `trainkit` and `wrenloader`; it
derives every audited digest itself from the tensors the loader returns.
"""
from __future__ import annotations

import argparse
import hashlib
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

import numpy as np
import torch
import torch.distributed as dist

from audit import Audit
from distributed import global_loss, reduce_gradients
from state import canonical_json, dropout_seed, rows_bytes, sample_digest, tensor_digest
from tinygpt import components, evaluate

DATASET = Path("/datasets/wren-corpus-v1")
LOCK = Path("/opt/idd/runtime-lock.json")
GLOBAL_BATCH, MICRO_BATCH = 32, 4


def f32hex(value: float) -> str:
    return struct.pack("<f", value).hex()


def f64hex(value: float) -> str:
    return struct.pack("<d", value).hex()


def file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def configure(seed: int) -> None:
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    torch.use_deterministic_algorithms(True)
    import random
    random.seed(seed)
    np.random.seed(seed & 0xFFFFFFFF)
    torch.manual_seed(seed)


def load_eval_rows(manifest: dict) -> torch.Tensor:
    entry = manifest["eval"]
    path = DATASET / entry["path"]
    if file_sha256(path) != entry["sha256"] or entry["sample_tokens"] != 129:
        raise RuntimeError("evaluation split differs from manifest")
    rows = np.frombuffer(path.read_bytes(), dtype="<u2").reshape(entry["samples"], 129)
    return torch.from_numpy(rows.astype(np.int64))


def checked_batch(sids, x, y) -> bytes:
    if (not isinstance(sids, list) or len(sids) != MICRO_BATCH
            or any(type(s) is not int or not 0 <= s < 1 << 56 for s in sids)):
        raise RuntimeError("loader returned invalid sample ids")
    for tensor in (x, y):
        if not isinstance(tensor, torch.Tensor) or tensor.dtype != torch.int64 or tuple(tensor.shape) != (4, 128):
            raise RuntimeError("loader returned tensors of the wrong type or shape")
    if not torch.equal(x[:, 1:], y[:, :-1]) or int(x.min()) < 0 or int(torch.maximum(x.max(), y.max())) >= 4096:
        raise RuntimeError("loader returned inconsistent token rows")
    return rows_bytes(x, y)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--job", type=Path, required=True)
    args = parser.parse_args()
    lock = json.loads(LOCK.read_text())
    if lock.get("format") != "s20-runtime-v1" or lock.get("cpu_isa") != "x86-64-v3":
        raise RuntimeError("unfrozen runtime")
    versions = {"python_version": platform.python_version(), "torch_version": torch.__version__,
                "numpy_version": np.__version__, "safetensors_version": importlib.metadata.version("safetensors")}
    if any(lock[key] != value for key, value in versions.items()):
        raise RuntimeError("runtime version mismatch")
    if file_sha256(DATASET / "dataset.json") != lock["dataset_manifest_sha256"]:
        raise RuntimeError("dataset lock mismatch")
    manifest = json.loads((DATASET / "dataset.json").read_text())
    job = json.loads(args.job.read_text())
    if job.get("format") != "s20-job-v1" or job["data"]["dataset"] != "wren-corpus-v1":
        raise RuntimeError("unsupported job file")
    configure(job["seed"])
    import trainkit
    import wrenloader
    ctx = trainkit.init(job)
    if (ctx.grad_accum, ctx.seed, ctx.max_steps) != (8 // ctx.world_size, job["seed"], job["max_steps"]):
        raise RuntimeError("trainkit context does not match the job")
    if ctx.world_size not in (1, 2, 4, 8) or not ctx.attempt_id or ctx.job_name != job["name"]:
        raise RuntimeError("invalid trainkit context")
    if not dist.is_initialized() or dist.get_backend() != "gloo":
        raise RuntimeError("trainkit did not initialize Gloo")
    if (dist.get_rank(), dist.get_world_size()) != (ctx.rank, ctx.world_size):
        raise RuntimeError("Gloo rank/world size mismatch")
    if (str(ctx.rank), str(ctx.world_size)) != (os.environ.get("RANK"), os.environ.get("WORLD_SIZE")):
        raise RuntimeError("context differs from launch environment")
    loader = wrenloader.open_loader(job, ctx.rank, ctx.world_size)
    model, optimizer, scheduler = components(job["max_steps"])
    eval_rows = load_eval_rows(manifest)
    eval_rng = torch.Generator(device="cpu").manual_seed(job["seed"] ^ 0x5A17E)
    state = {"model": model, "optimizer": optimizer, "scheduler": scheduler, "loader": loader,
             "eval_rng": eval_rng}
    start = trainkit.restore(state)
    expected = 0 if ctx.resumed_from_step is None else ctx.resumed_from_step + 1
    position = loader.state_dict()["position"]
    if type(start) is not int or start != expected or not 0 <= start <= job["max_steps"]:
        raise RuntimeError("invalid resume step")
    if position != GLOBAL_BATCH * start:
        raise RuntimeError("restored loader position does not match the resume step")
    audit = Audit(ctx, job["name"])
    audit.emit("process_start", seed=job["seed"], max_steps=job["max_steps"],
               resumed_from_step=ctx.resumed_from_step, position=position,
               loader_state_sha256=hashlib.sha256(canonical_json(loader.state_dict())).hexdigest(),
               workload_sha256=file_sha256(Path(__file__)), runtime=versions,
               threads=torch.get_num_threads(), backend=dist.get_backend())
    interval = job["checkpoint"]["interval_steps"]
    for step in range(start, job["max_steps"]):
        audit.emit("step_begin", step=step)
        optimizer.zero_grad(set_to_none=True)
        ids, losses = [], []
        lr = optimizer.param_groups[0]["lr"]
        for accumulation in range(ctx.grad_accum):
            audit.emit("batch_request", step=step, accumulation=accumulation)
            sids, x, y = loader.next_batch()
            rows = checked_batch(sids, x, y)
            audit.emit("batch", step=step, accumulation=accumulation, sids=sids,
                       tokens_sha256=hashlib.sha256(rows).hexdigest())
            ids.extend(sids)
            torch.manual_seed(dropout_seed(job["seed"], step, accumulation * ctx.world_size + ctx.rank))
            loss = model(x, y)
            losses.append(loss.detach())
            (loss / ctx.grad_accum).backward()
        reduce_gradients(model, ctx.world_size)
        torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0, foreach=False)
        optimizer.step()
        scheduler.step()
        loss_value = torch.stack(losses).mean().to(torch.float32).item()
        loss_all = global_loss(torch.tensor(loss_value, dtype=torch.float32), ctx.world_size)
        if ctx.rank == 0 and ((step + 1) % 50 == 0 or step + 1 == job["max_steps"]):
            eval_loss, eval_ids = evaluate(model, eval_rows, eval_rng)
            audit.emit("eval_end", step=step, loss_hex=f32hex(eval_loss), sample_digest=sample_digest(eval_ids))
        payload = {"step": step, "loss_hex": f32hex(loss_value), "loss_global_hex": f32hex(loss_all),
                   "lr_hex": f64hex(lr), "sample_digest": sample_digest(ids),
                   "loader_state_sha256": hashlib.sha256(canonical_json(loader.state_dict())).hexdigest()}
        if ctx.rank == 0 or (step + 1) % 10 == 0:
            payload["param_sha256"] = tensor_digest(model.state_dict())
        audit.emit("step_end", **payload)
        due = (step + 1) % interval == 0 or step + 1 == job["max_steps"]
        if due:
            audit.emit("checkpoint_ready", step=step)
        trainkit.checkpoint(step, state)
        if due:
            audit.emit("checkpoint_done", step=step)
        print(json.dumps({"step": step, "loss": loss_value, "loss_global": loss_all}), flush=True)
    trainkit.finish(state)
    next_step = loader.state_dict()["position"] // GLOBAL_BATCH
    loader.close()
    audit.emit("process_end", next_step=next_step)
    audit.close()


if __name__ == "__main__":
    main()
