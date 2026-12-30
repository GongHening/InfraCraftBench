#!/usr/bin/env python3
"""Independent platform-free trajectory/state oracle using the real GPT workload.

Only run by an evaluator in the pinned environment. Never imports submission code.
"""
from __future__ import annotations
import argparse
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import random
import struct
import sys

ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2",
       "ATEN_CPU_CAPABILITY": "avx2", "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--lock", type=Path, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--steps", type=int, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if any(os.environ.get(key) != value for key, value in ENV.items()):
        raise RuntimeError("reference interpreter must start with the frozen environment")
    workload = Path(__file__).resolve().parent / "oracle_workload"
    sys.path.insert(0, str(workload))
    import numpy as np
    import torch
    from corpus import Corpus
    from sampling import CanonicalLoader, dropout_seed, sample_digest
    from state import capture, snapshot_digest, tensor_digest
    from tinygpt import components, evaluate
    lock = json.loads(args.lock.read_text())
    versions = {"python_version": platform.python_version(), "torch_version": torch.__version__,
                "numpy_version": np.__version__, "safetensors_version": importlib.metadata.version("safetensors")}
    if lock["format"] != "f3-runtime-v1" or any(lock.get(k) != v for k, v in versions.items()):
        raise RuntimeError("reference runtime does not match lock")
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    torch.use_deterministic_algorithms(True)
    random.seed(args.seed)
    np.random.seed(args.seed & 0xffffffff)
    torch.manual_seed(args.seed)
    corpus = Corpus(args.dataset)
    if corpus.manifest_sha256 != lock["dataset_manifest_sha256"]:
        raise RuntimeError("reference dataset does not match lock")
    loader = CanonicalLoader(corpus, args.seed)
    model, optimizer, scheduler = components(args.steps)
    eval_rng = torch.Generator(device="cpu").manual_seed(args.seed ^ 0x45A17E)
    live = {"model": model, "optimizer": optimizer, "scheduler": scheduler, "loader": loader, "eval_rng": eval_rng}
    records = []
    for step in range(args.steps):
        optimizer.zero_grad(set_to_none=True)
        ids_all, losses = [], []
        learning_rate = optimizer.param_groups[0]["lr"]
        for microbatch in range(8):
            ids, inputs, targets = loader.next_batch()
            ids_all.extend(ids)
            torch.manual_seed(dropout_seed(args.seed, step, microbatch))
            loss = model(inputs, targets)
            losses.append(loss.detach())
            (loss / 8).backward()
        torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0, foreach=False)
        optimizer.step()
        scheduler.step()
        value = torch.stack(losses).mean().to(torch.float32).item()
        row = {"step": step, "loss_hex": struct.pack("<f", value).hex(),
               "lr_hex": struct.pack("<d", learning_rate).hex(), "sample_digest": sample_digest(ids_all),
               "param_sha256": tensor_digest(model.state_dict())}
        if (step + 1) % 50 == 0 or step + 1 == args.steps:
            value, eval_ids = evaluate(model, corpus, eval_rng)
            row["evaluation"] = {"loss_hex": struct.pack("<f", value).hex(), "sample_digest": sample_digest(eval_ids)}
        row["state"] = snapshot_digest(capture(live, step))
        records.append(row)
    result = {"format": "f3-reference-v1", "seed": args.seed, "max_steps": args.steps,
              "runtime": versions, "dataset_manifest_sha256": corpus.manifest_sha256,
              "steps": records, "final_param_sha256": tensor_digest(model.state_dict())}
    args.out.write_text(json.dumps(result, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
