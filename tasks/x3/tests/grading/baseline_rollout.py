#!/usr/bin/env python3
"""Evaluator sampler-cost calibration (alpha) on one rollout node.

Run by the driver with the frozen runtime image, the determinism environment and the
evaluator workload copy, alone in a cgroup with the rollout Pod's CPU shape. It loads the
dataset's initial policy, generates 16 fixed calibration samples with the immutable
sampler and prints {"positions": P, "elapsed_ns": T}; the grader takes the median of
five runs of T/P as seconds-per-position alpha (spec.md section 5.9).
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
import time

HERE = Path(__file__).resolve().parent
ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2", "ATEN_CPU_CAPABILITY": "avx2",
       "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--samples", type=int, default=16)
    args = parser.parse_args()
    for key, value in ENV.items():
        if os.environ.get(key) != value:
            raise SystemExit("baseline requires the determinism environment: " + key)
    sys.path.insert(0, str(HERE / "oracle_workload"))
    import torch
    import policy
    import sampler
    from prompts import PromptSet
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    torch.use_deterministic_algorithms(True)
    prompt_set = PromptSet(args.dataset)
    model = policy.load_initial(prompt_set)
    positions, elapsed = 0, 0
    for index in range(args.samples):
        prompt_id = (index * 7919) % prompt_set.count
        prompt = prompt_set.tokens(prompt_id)
        key = sampler.sample_key(20261109, prompt_id, 0, index)
        started = time.perf_counter_ns()
        completion = sampler.generate(model, prompt, key)
        elapsed += time.perf_counter_ns() - started
        positions += sampler.work(len(prompt), len(completion.tokens))
    print(json.dumps({"positions": positions, "elapsed_ns": elapsed}))


if __name__ == "__main__":
    main()
