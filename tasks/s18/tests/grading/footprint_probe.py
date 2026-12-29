#!/usr/bin/env python3
"""Evaluator footprint probe F(node, k) (measurements.md); run by the driver in a worker cgroup.

Imports the frozen runtime, builds OspreyLM(k) canonically, runs one canonical
slot (step = warm-up, slot 0) forward and backward with the memory path enabled,
keeps parameters and gradients alive for 5 s and exits. The driver records the
node's memory peak while this runs; this program reports nothing itself.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import sys
import time

HERE = Path(__file__).resolve().parent


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--rows", type=int, required=True)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--warmup", type=int, default=20)
    parser.add_argument("--hold-seconds", type=float, default=5.0)
    args = parser.parse_args()
    sys.path.insert(0, str(HERE / "oracle_workload"))
    import torch
    from corpus import Corpus
    from model import SLOTS, build_model
    from noise import SlotNoise
    from sampling import EpochPermutations, dropout_seed, slot_sample_ids
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    torch.use_deterministic_algorithms(True)
    corpus = Corpus(args.dataset)
    model = build_model(args.seed, {"memory_log2_rows": args.rows, "memory_warmup_steps": args.warmup})
    ids = slot_sample_ids(EpochPermutations(corpus.train_samples, args.seed), args.warmup, 0)
    x, y = corpus.batch(ids, "train")
    x = SlotNoise(args.seed, 0).corrupt(x)
    torch.manual_seed(dropout_seed(args.seed, args.warmup, 0))
    loss = model(x, y, True)
    (loss / SLOTS).backward()
    alive = [p.grad for p in model.parameters()]
    time.sleep(args.hold_seconds)
    return 0 if all(g is not None for g in alive) else 1


if __name__ == "__main__":
    sys.exit(main())
