#!/usr/bin/env python3
"""Evaluator-owned single-process reference trajectory for S19.

Runs the four immutable stages of oracle_workload/heron_workload in one process,
with no participant code: for each micro-batch in ascending order, the four stage
forwards (each preceded by its canonical dropout seed) and the backward of the
canonical objective; then canonical global clipping and the AdamW/cosine updates
of every stage; evaluation when due; and full per-stage state digests after
every step (the same codec the stage shards use).

Must be launched with the frozen interpreter: python -I -B replay.py ...
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2", "ATEN_CPU_CAPABILITY": "avx2",
       "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
FORMAT = "s19-reference-v1"


def run(seed: int, micro_batches: int, seq_len: int, max_steps: int, dataset: Path, lock_path: Path) -> dict:
    sys.path.insert(0, str(HERE / "oracle_workload"))
    from heron_workload import runtime
    lock = runtime.configure(lock_path)
    import torch
    from heron_workload.corpus import Corpus
    from heron_workload.model import build_stage, components, eval_generator
    from heron_workload.numerics import (accumulate_loss, apply_clip, clip_coefficient, f32hex, f64hex,
                                         objective, parameter_norms)
    from heron_workload.sampling import CanonicalFeed, dropout_seed, eval_ids, is_eval_step, sample_digest
    from heron_workload.state import capture_stage, parameter_digest, shard_digest

    corpus = Corpus(dataset)
    if corpus.manifest_sha256 != lock["dataset_manifest_sha256"]:
        raise RuntimeError("dataset manifest differs from the runtime lock")
    feed = CanonicalFeed(corpus, seed, seq_len)
    generator = eval_generator(seed)
    stages = [build_stage(seed, index) for index in range(4)]
    updates = [components(stage, max_steps) for stage in stages]
    job = {"seed": seed, "micro_batches": micro_batches, "seq_len": seq_len, "max_steps": max_steps}
    records = []
    for step in range(max_steps):
        batches = feed.step_batches(step, micro_batches)
        learning_rate = updates[0][0].param_groups[0]["lr"]
        total, microbatches, step_ids = None, [], []
        for mb, (ids, inputs, targets) in enumerate(batches):
            hidden = inputs
            for index, stage in enumerate(stages):
                torch.manual_seed(dropout_seed(seed, step, mb, index))
                hidden = stage(hidden, targets) if index == 3 else stage(hidden)
            loss = hidden
            objective(loss, len(ids)).backward()
            total = accumulate_loss(total, loss, len(ids))
            microbatches.append({"rows": len(ids), "sample_digest": sample_digest(ids), "loss_hex": f32hex(loss)})
            step_ids.extend(ids)
        norm, coefficient = clip_coefficient(torch.cat([parameter_norms(stage) for stage in stages]))
        for stage, (optimizer, scheduler) in zip(stages, updates):
            apply_clip(stage, coefficient)
            optimizer.step()
            scheduler.step()
            optimizer.zero_grad(set_to_none=True)
        row = {"step": step, "lr_hex": f64hex(learning_rate), "grad_norm_hex": f32hex(norm),
               "loss_hex": f32hex(total), "sample_digest": sample_digest(step_ids), "microbatches": microbatches}
        if is_eval_step(step, max_steps):
            ids = eval_ids(generator, corpus, seq_len)
            inputs, targets = corpus.batch(ids, "eval", seq_len)
            for stage in stages:
                stage.eval()
            with torch.no_grad():
                hidden = inputs
                for index, stage in enumerate(stages):
                    hidden = stage(hidden, targets) if index == 3 else stage(hidden)
            for stage in stages:
                stage.train()
            row["eval"] = {"loss_hex": f32hex(hidden), "sample_digest": sample_digest(ids)}
        stage_rows = []
        for index, (stage, (optimizer, scheduler)) in enumerate(zip(stages, updates)):
            owns_data = index in (0, 3)
            state = {"stage": index, "module": stage, "optimizer": optimizer, "scheduler": scheduler, "job": job,
                     "dataset_manifest_sha256": corpus.manifest_sha256,
                     "feed": feed if owns_data else None, "eval_generator": generator if owns_data else None}
            stage_rows.append({"param_sha256": parameter_digest(stage),
                               "state": shard_digest(capture_stage(state, step))})
        row["stages"] = stage_rows
        records.append(row)
    return {"format": FORMAT, "seed": seed, "micro_batches": micro_batches, "seq_len": seq_len,
            "max_steps": max_steps, "runtime": runtime.runtime_versions(),
            "dataset_manifest_sha256": corpus.manifest_sha256, "steps": records}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--micro-batches", type=int, required=True)
    parser.add_argument("--seq-len", type=int, choices=[128, 256, 512, 1024], required=True)
    parser.add_argument("--steps", type=int, required=True)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--lock", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if any(os.environ.get(key) != value for key, value in ENV.items()):
        parser.error("start the reference with the frozen determinism environment")
    if not 1 <= args.micro_batches <= 32 or not 1 <= args.steps <= 100000:
        parser.error("micro-batches/steps out of range")
    result = run(args.seed, args.micro_batches, args.seq_len, args.steps, args.dataset, args.lock)
    temporary = args.out.with_suffix(".partial")
    temporary.write_text(json.dumps(result, separators=(",", ":"), allow_nan=False))
    temporary.replace(args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
