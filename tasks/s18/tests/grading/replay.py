#!/usr/bin/env python3
"""Evaluator-owned single-process canonical replay for S18 (no participant imports).

Implements workload.md's canonical step independently of any platform: per-slot
gradients with all gradients absent, slot-ordered float32 fold on
osprey-flat-v2 blocks (evaluator layout.py), canonical blockwise AdamW from the
immutable optim_math module, per-slot noise streams and the rank-0 evaluation
stream. Because the canonical step does not depend on the world size, one
process reproduces every world size and resharded schedule.

Run with the frozen interpreter and the determinism environment:
  replay.py --dataset D --lock LOCK --seed S --max-steps N --rows K --warmup W --out OUT
            [--init-state DIR] [--dump-at STEP --dump-dir DIR]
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
import sys

HERE = Path(__file__).resolve().parent
ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2", "ATEN_CPU_CAPABILITY": "avx2",
       "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}


def f32(value: float) -> str:
    return struct.pack("<f", value).hex()


def f64(value: float) -> str:
    return struct.pack("<d", value).hex()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--lock", type=Path, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--max-steps", type=int, required=True)
    parser.add_argument("--rows", type=int, required=True)
    parser.add_argument("--warmup", type=int, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--init-state", type=Path)
    parser.add_argument("--dump-at", type=int)
    parser.add_argument("--dump-dir", type=Path)
    args = parser.parse_args()
    if any(os.environ.get(key) != value for key, value in ENV.items()):
        raise SystemExit("replay must start with the frozen determinism environment")
    sys.path.insert(0, str(HERE / "oracle_workload"))
    sys.path.insert(1, str(HERE))
    import numpy as np
    import torch
    import layout as L
    from corpus import Corpus
    from digest import dense_digest, full_digest
    from model import SLOTS, build_model, evaluate
    from noise import SlotNoise
    from optim_math import EVAL_INTERVAL, adamw_block, global_loss, group_active, group_lr
    from sampling import EpochPermutations, dropout_seed, sample_digest, slot_sample_ids

    lock = json.loads(args.lock.read_text())
    versions = {"python_version": platform.python_version(), "torch_version": torch.__version__,
                "numpy_version": np.__version__, "safetensors_version": importlib.metadata.version("safetensors")}
    if lock.get("format") != "f3-runtime-v1" or any(lock.get(k) != v for k, v in versions.items()):
        raise SystemExit("replay runtime differs from the runtime lock")
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    torch.use_deterministic_algorithms(True)
    corpus = Corpus(args.dataset)
    if corpus.manifest_sha256 != lock["dataset_manifest_sha256"]:
        raise SystemExit("dataset differs from the runtime lock")

    model = build_model(args.seed, {"memory_log2_rows": args.rows, "memory_warmup_steps": args.warmup})
    lay = L.layout(args.rows)
    params = dict(model.named_parameters())
    if [(n, tuple(p.shape)) for n, p in params.items()] != [(e.name, e.shape) for e in lay.entries]:
        raise SystemExit("workload parameters differ from the evaluator parameter table")
    B = L.BLOCK
    P = torch.zeros(lay.n_pad, dtype=torch.float32)
    M = torch.zeros(lay.n_pad, dtype=torch.float32)
    V = torch.zeros(lay.n_pad, dtype=torch.float32)
    counters = {"dense": 0, "memory": 0}
    noise = [SlotNoise(args.seed, m) for m in range(SLOTS)]
    eval_rng = torch.Generator(device="cpu").manual_seed(args.seed ^ 0x45A17E)
    initial_eval_hex = eval_rng.get_state().numpy().tobytes().hex()

    def unflatten():
        with torch.no_grad():
            for e in lay.entries:
                params[e.name].copy_(P[e.offset:e.end].view(e.shape))

    def load_raw(path: Path, target):
        data = path.read_bytes()
        if len(data) != lay.n_pad * 4:
            raise SystemExit("init state section has the wrong size: " + path.name)
        target.copy_(torch.frombuffer(bytearray(data), dtype=torch.float32))

    start = 0
    if args.init_state is not None:
        state = json.loads((args.init_state / "state.json").read_text())
        if (state["seed"], state["rows"], state["warmup"], state["max_steps"]) != (
                args.seed, args.rows, args.warmup, args.max_steps):
            raise SystemExit("init state belongs to another job configuration")
        load_raw(args.init_state / "params.f32", P)
        load_raw(args.init_state / "exp_avg.f32", M)
        load_raw(args.init_state / "exp_avg_sq.f32", V)
        counters = {"dense": state["dense_step"], "memory": state["memory_step"]}
        for m, value in enumerate(state["slot_noise"]):
            noise[m].load_state_dict({"format": "osprey-slot-noise-v1", "slot": m, "state": value})
        eval_rng.set_state(torch.tensor(list(bytes.fromhex(state["eval_rng_hex"])), dtype=torch.uint8))
        unflatten()
        start = state["step"] + 1
    else:
        with torch.no_grad():
            for e in lay.entries:
                P[e.offset:e.end].copy_(params[e.name].detach().reshape(-1))

    def block_hashes(tensor):
        array = tensor.numpy()
        return [hashlib.sha256(memoryview(array[b * B:(b + 1) * B])).hexdigest() for b in range(lay.num_blocks)]

    def state_record(step):
        rng_bytes = eval_rng.get_state().numpy().tobytes()
        return {"counters": dict(counters), "data_cursor": 48 * (step + 1),
                "eval_rng_sha256": hashlib.sha256(rng_bytes).hexdigest(), "eval_rng_hex": rng_bytes.hex(),
                "slot_noise": [n.state_dict()["state"] for n in noise],
                "sections": {"params": hashlib.sha256(memoryview(P.numpy())).hexdigest(),
                             "exp_avg": hashlib.sha256(memoryview(M.numpy())).hexdigest(),
                             "exp_avg_sq": hashlib.sha256(memoryview(V.numpy())).hexdigest()},
                "blocks": {"params": block_hashes(P), "exp_avg": block_hashes(M), "exp_avg_sq": block_hashes(V)}}

    def dump(step):
        directory = args.dump_dir
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "params.f32").write_bytes(P.numpy().tobytes())
        (directory / "exp_avg.f32").write_bytes(M.numpy().tobytes())
        (directory / "exp_avg_sq.f32").write_bytes(V.numpy().tobytes())
        # torch rounds float32 -> bfloat16 to nearest-even, like Osprey 0.9's ckptd compaction.
        (directory / "exp_avg_sq.bf16").write_bytes(V.to(torch.bfloat16).view(torch.int16).numpy().tobytes())
        (directory / "state.json").write_text(json.dumps({
            "step": step, "seed": args.seed, "rows": args.rows, "warmup": args.warmup, "max_steps": args.max_steps,
            "dense_step": counters["dense"], "memory_step": counters["memory"],
            "eval_rng_hex": eval_rng.get_state().numpy().tobytes().hex(),
            "initial_eval_rng_hex": initial_eval_hex,
            "slot_noise": [n.state_dict()["state"] for n in noise]}))

    permutations = EpochPermutations(corpus.train_samples, args.seed)
    initial = {"step": start - 1, "dense_sha256": dense_digest(model), "full_sha256": full_digest(model),
               "blocks": {"params": block_hashes(P), "exp_avg": block_hashes(M), "exp_avg_sq": block_hashes(V)}}
    records = []
    for step in range(start, args.max_steps):
        use_memory = step >= args.warmup
        folded = None
        slots, losses = [], []
        for m in range(SLOTS):
            ids = slot_sample_ids(permutations, step, m)
            x, y = corpus.batch(ids, "train")
            x = noise[m].corrupt(x)
            for parameter in params.values():
                parameter.grad = None
            torch.manual_seed(dropout_seed(args.seed, step, m))
            loss = model(x, y, use_memory)
            (loss / SLOTS).backward()
            value = loss.detach().to(torch.float32).item()
            gradient = torch.zeros(lay.n_pad, dtype=torch.float32)
            for e in lay.entries:
                grad = params[e.name].grad
                if grad is not None:
                    gradient[e.offset:e.end].copy_(grad.reshape(-1))
            if folded is None:
                folded = gradient
            else:
                folded.add_(gradient)
            slots.append({"slot": m, "loss_hex": f32(value), "sample_digest": sample_digest(ids),
                          "noise_digest": noise[m].digest()})
            losses.append(value)
        rates = {}
        for group in ("dense", "memory"):
            if not group_active(group, step, args.warmup):
                continue
            counters[group] += 1
            lr = group_lr(group, step, args.max_steps)
            rates[group] = f64(lr)
            first = 0 if group == "dense" else lay.dense_blocks
            last = lay.dense_blocks if group == "dense" else lay.num_blocks
            for b in range(first, last):
                window = slice(b * B, (b + 1) * B)
                adamw_block(P[window], folded[window], M[window], V[window], group=group, lr=lr,
                            step=counters[group])
        for parameter in params.values():
            parameter.grad = None
        unflatten()
        row = {"step": step, "slots": slots, "loss_global_hex": f32(global_loss(losses)),
               "lr_hex": rates["dense"], "group_lr_hex": rates,
               "dense_sha256": dense_digest(model), "full_sha256": full_digest(model)}
        if (step + 1) % EVAL_INTERVAL == 0 or step + 1 == args.max_steps:
            value, ids = evaluate(model, corpus, eval_rng, use_memory)
            row["evaluation"] = {"loss_hex": f32(value), "sample_digest": sample_digest(ids)}
        row["gradient_blocks"] = block_hashes(folded)
        row["state"] = state_record(step)
        records.append(row)
        if args.dump_at == step and args.dump_dir is not None:
            dump(step)
    args.out.write_text(json.dumps({
        "format": "s18-reference-v1", "seed": args.seed, "max_steps": args.max_steps, "rows": args.rows,
        "warmup": args.warmup, "start_step": start, "runtime": versions,
        "dataset_manifest_sha256": corpus.manifest_sha256, "layout": lay.describe(), "initial": initial,
        "steps": records}, separators=(",", ":"), allow_nan=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
