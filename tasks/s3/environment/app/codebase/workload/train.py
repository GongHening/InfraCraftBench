#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable benchmark workload. The runner implements the imported idtrain API."""
from __future__ import annotations
import argparse
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import random
import struct

DETERMINISM_ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2",
                   "ATEN_CPU_CAPABILITY": "avx2", "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
for _key, _value in DETERMINISM_ENV.items():
    if os.environ.get(_key) != _value:
        raise RuntimeError("determinism environment mismatch: " + _key)

import numpy as np
import torch
import torch.distributed as dist
from distributed import reduce_gradients, global_loss
from audit import Audit
from corpus import Corpus, file_sha256
from sampling import dropout_seed, sample_digest
from state import tensor_digest, capture, snapshot_digest
from tinygpt import components, evaluate
from padding import allocate as allocate_padding, digest as padding_digest


def f32hex(value):
    return struct.pack("<f", value).hex()


def f64hex(value):
    return struct.pack("<d", value).hex()


def configure(seed: int):
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    torch.use_deterministic_algorithms(True)
    random.seed(seed)
    np.random.seed(seed & 0xffffffff)
    torch.manual_seed(seed)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--job", type=Path, required=True)
    args = parser.parse_args()
    lock = json.loads(Path("/opt/idd/runtime-lock.json").read_text())
    if lock["format"] != "f3-runtime-v1" or lock["cpu_isa"] != "x86-64-v3":
        raise RuntimeError("unfrozen runtime")
    versions = {"python_version": platform.python_version(), "torch_version": torch.__version__,
                "numpy_version": np.__version__, "safetensors_version": importlib.metadata.version("safetensors")}
    if any(lock[key] != value for key, value in versions.items()):
        raise RuntimeError("runtime version mismatch")
    job = json.loads(args.job.read_text())
    if job["script"] != "/opt/idd/train/train.py" or job["args"] != [] or job["world_size"] != 4 or job.get("state_pad_mb") != 1536:
        raise RuntimeError("unsupported workload configuration")
    configure(job["seed"])
    import idtrain
    ctx = idtrain.init()
    if (ctx.world_size, ctx.grad_accum, ctx.seed, ctx.max_steps) != (job["world_size"], 8 // job["world_size"], job["seed"], job["max_steps"]):
        raise RuntimeError("idtrain context does not match accepted job")
    if ctx.skip_ranges or not ctx.job_id or not ctx.attempt_id:
        raise RuntimeError("invalid S3 context")
    if not dist.is_initialized() or dist.get_backend() != "gloo":
        raise RuntimeError("idtrain did not initialize Gloo")
    if (dist.get_rank(), dist.get_world_size()) != (ctx.rank, ctx.world_size):
        raise RuntimeError("Gloo rank/world-size mismatch")
    corpus = Corpus("/datasets/corpus-v1")
    if corpus.manifest_sha256 != lock["dataset_manifest_sha256"]:
        raise RuntimeError("dataset lock mismatch")
    loader = idtrain.data_loader("corpus-v1", 128, 4)
    model, optimizer, scheduler = components(job["max_steps"])
    eval_rng = torch.Generator(device="cpu").manual_seed(job["seed"] ^ 0x45A17E)
    state = {"model": model, "optimizer": optimizer, "scheduler": scheduler,
             "loader": loader, "eval_rng": eval_rng, "pad": allocate_padding(job["seed"])}
    expected_pad = padding_digest(state["pad"])
    start = idtrain.restore(state)
    if type(start) is not int or not 0 <= start <= job["max_steps"]:
        raise RuntimeError("invalid resume step")
    expected_start = 0 if ctx.resumed_from_step is None else ctx.resumed_from_step + 1
    if start != expected_start or loader.state_dict()["cursor"] != start * 32:
        raise RuntimeError("restore step/data mismatch")
    if padding_digest(state["pad"]) != expected_pad:
        raise RuntimeError("restored padding bytes changed")
    audit = Audit(ctx)
    audit.emit("process_start", seed=job["seed"], max_steps=job["max_steps"],
               workload_sha256=file_sha256(Path(__file__)), runtime=versions,
               determinism_env=DETERMINISM_ENV, threads=torch.get_num_threads(), backend=dist.get_backend(), pad_sha256=expected_pad)
    for step in range(start, job["max_steps"]):
        if idtrain.should_stop():
            audit.emit("stopped", next_step=step)
            break
        audit.emit("step_begin", step=step)
        optimizer.zero_grad(set_to_none=True)
        sample_ids, losses = [], []
        lr = optimizer.param_groups[0]["lr"]
        for accumulation in range(ctx.grad_accum):
            microbatch = accumulation * ctx.world_size + ctx.rank
            ids, x, y = loader.next_batch()
            sample_ids.extend(ids)
            torch.manual_seed(dropout_seed(job["seed"], step, microbatch))
            loss = model(x, y)
            losses.append(loss.detach())
            (loss / ctx.grad_accum).backward()
        reduce_gradients(model, ctx.world_size)
        torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0, foreach=False)
        optimizer.step()
        scheduler.step()
        loss_value = torch.stack(losses).mean().to(torch.float32).item()
        metrics = {"loss_global": global_loss(torch.tensor(loss_value, dtype=torch.float32), ctx.world_size), "loss_rank": loss_value, "lr": lr}
        if ctx.rank == 0 and ((step + 1) % 50 == 0 or step + 1 == job["max_steps"]):
            eval_loss, eval_ids = evaluate(model, corpus, eval_rng)
            metrics["eval_loss"] = eval_loss
            audit.emit("eval_end", step=step, loss_hex=f32hex(eval_loss), sample_digest=sample_digest(eval_ids))
        payload = {"step": step, "loss_hex": f32hex(loss_value), "loss_global_hex": f32hex(metrics["loss_global"]),
                   "lr_hex": f64hex(lr), "sample_digest": sample_digest(sample_ids)}
        if ctx.rank == 0 or (step + 1) % 10 == 0:
            payload["param_sha256"] = tensor_digest(model.state_dict())
        audit.emit("step_end", **payload)
        idtrain.log(step, metrics)
        due = (step + 1) % job["checkpoint"]["interval_steps"] == 0 or step + 1 == job["max_steps"]
        if due:
            audit.emit("checkpoint_ready", step=step, state_digest=snapshot_digest(capture(state, step)), pad_sha256=expected_pad)
        idtrain.checkpoint(step, state)
        if due:
            audit.emit("checkpoint_done", step=step)
        print(json.dumps({"step": step, **metrics}, allow_nan=False), flush=True)
    idtrain.finish()
    audit.emit("process_end", next_step=loader.state_dict()["cursor"] // 32, pad_sha256=padding_digest(state["pad"]))
    audit.close()


if __name__ == "__main__":
    main()
