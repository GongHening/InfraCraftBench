#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deterministic generator of the synthetic Heron workload job specifications.

The output depends only on --seed. It never reads the corpus and never contains
sample IDs or expected values; it only fixes job shapes, names and seeds.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path


def job_seed(seed: int, label: str) -> int:
    digest = hashlib.sha256(f"heron-job\0{seed}\0{label}".encode()).digest()
    return int.from_bytes(digest[:8], "little") & ((1 << 63) - 1)


def v2(seed: int, label: str, seed_label: str | None = None, *, micro_batches: int, seq_len: int = 128,
       steps: int = 6, schedule: str = "1f1b", recompute: bool = False, interval: int = 3, keep: int = 3) -> dict:
    """Variants with the same micro-batch plan share the training seed named by seed_label."""
    return {"api_version": "heron/v2", "name": f"{label}-{seed % 100000}",
            "seed": job_seed(seed, seed_label or label),
            "max_steps": steps, "stages": 4, "global_batch": 32, "micro_batches": micro_batches,
            "seq_len": seq_len, "schedule": schedule, "activation_recompute": recompute,
            "checkpoint": {"interval_steps": interval, "keep_last": keep}}


def workloads(seed: int) -> dict[str, dict]:
    jobs = {}
    for count in (1, 3, 5, 8, 12):
        jobs[f"wl-s19-pp-m{count}"] = v2(seed, f"pp-m{count}", micro_batches=count)
    # Crosses the evaluation after step 39.
    jobs["wl-s19-pp-m6"] = v2(seed, "pp-m6", micro_batches=6, steps=41, interval=16)
    jobs["wl-s19-recompute"] = v2(seed, "recompute", micro_batches=7, recompute=True)
    jobs["wl-s19-gpipe"] = v2(seed, "gpipe", "pp-m6", micro_batches=6, schedule="gpipe")
    jobs["wl-s19-v1"] = {"name": f"v1-{seed % 100000}", "seed": job_seed(seed, "pp-m8"), "max_steps": 6,
                         "micro_batch_size": 4, "seq_len": 128, "checkpoint_every_seconds": 60, "keep_last": 3}
    jobs["wl-s19-long"] = v2(seed, "long", micro_batches=8, seq_len=1024, steps=3, recompute=True,
                             interval=3, keep=2)
    jobs["wl-s19-perf"] = v2(seed, "perf", micro_batches=8, seq_len=256, steps=16, interval=8, keep=2)
    jobs["wl-s19-ft"] = v2(seed, "ft", micro_batches=6, steps=12, interval=2)
    jobs["wl-s19-ft-crashloop"] = v2(seed, "crashloop", "ft", micro_batches=6, steps=12, interval=8)
    jobs["wl-s19-ft-relapse"] = {**v2(seed, "relapse", "ft", micro_batches=6, steps=12, interval=4),
                                 "recovery_mode": "local_stage"}
    jobs["wl-s19-slowlink"] = v2(seed, "slowlink", "pp-m6", micro_batches=6)
    jobs["wl-s19-local"] = {**v2(seed, "local", micro_batches=6, steps=42, interval=16), "recovery_mode": "local_stage"}
    return jobs


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.seed < 0:
        parser.error("seed must be non-negative")
    args.out.mkdir(parents=True, exist_ok=True)
    for name, spec in workloads(args.seed).items():
        (args.out / (name + ".json")).write_text(json.dumps(spec, indent=2, sort_keys=True) + "\n")
    print(json.dumps(sorted(workloads(args.seed))))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
