#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deterministic generator of the public X3 job specifications (synthetic workload).

`python3 gen_jobs.py FAMILY SEED` prints the job specs of one case of a family. README.md
lists the graded families, the submitted `total_updates` and the further tenancy jobs, which
are derived from the first one. Fault instants and probe matrices are evaluator plan details
and are not produced here. The values are authored development parameters, not a trace.
"""
from __future__ import annotations

import json
import sys

INT64_MAX = (1 << 63) - 1
FAMILIES = {
    # family: (tenant, total_updates, rollout_workers, staleness, publish_every, interval, keep_last, buffer)
    "deploy": [("orchid", 4, 2, 1, 1, 2, 2, 128)],
    "clean": [("orchid", 24, 4, 2, 1, 4, 2, 256)],
    "scale1": [("orchid", 12, 1, 2, 1, 4, 2, 256)],
    "onpolicy": [("orchid", 16, 2, 0, 1, 4, 2, 64)],
    "rollout_faults": [("orchid", 20, 4, 1, 1, 4, 2, 128)],
    "trainer_faults": [("orchid", 24, 4, 2, 1, 3, 2, 256)],
    "control_faults": [("orchid", 20, 4, 2, 1, 4, 2, 256)],
    "reward_faults": [("orchid", 16, 3, 2, 1, 4, 2, 192)],
    "restart": [("orchid", 24, 4, 2, 1, 4, 2, 256)],
    "memory": [("orchid", 48, 4, 3, 2, 6, 2, 64)],
    "hotswap": [("orchid", 16, 2, 1, 1, 4, 2, 64)],
    "tenancy": [("orchid", 12, 2, 2, 2, 4, 2, 128), ("basalt", 12, 2, 2, 1, 4, 2, 128)],
    "api": [("orchid", 6, 1, 1, 1, 2, 2, 64), ("orchid", 4, 1, 0, 1, 2, 1, 32)],
    "sdk_live": [("orchid", 4, 1, 1, 1, 2, 2, 64)],
    "adaptive_a": [("orchid", 10, 4, 1, 1, 4, 2, 64)],
    "adaptive_b": [("orchid", 10, 4, 1, 1, 4, 2, 64)],
}
INITIAL_VERSION = {
    "deploy": lambda seed: 0,
    "api": lambda seed: INT64_MAX - 64 - seed,
    "tenancy": lambda seed: 1 << 40,
    "sdk_live": lambda seed: (1 << 62) + seed,
}


def jobs(family: str, seed: int) -> list:
    if family not in FAMILIES or type(seed) is not int or not 0 <= seed <= INT64_MAX:
        raise ValueError("unknown family or invalid seed")
    initial = INITIAL_VERSION.get(family, lambda s: 9007199254740993 + s)(seed)
    result = []
    for index, (tenant, total, workers, staleness, every, interval, keep, buffer) in enumerate(FAMILIES[family]):
        result.append({"tenant": tenant, "spec": {
            "name": "%s-%d-%d" % (family.replace("_", "-"), seed, index), "seed": seed * 1000003 + index,
            "initial_version": initial, "total_updates": total, "rollout_workers": workers,
            "max_staleness": {"versions": staleness}, "weight_sync": {"publish_every_updates": every},
            "checkpoint": {"interval_updates": interval, "keep_last": keep}, "buffer": {"max_samples": buffer}}})
    if family in ("adaptive_a", "adaptive_b"):
        # Same inputs on fresh clusters. Only a later HTTP decision distinguishes the runs.
        result[0]["spec"]["name"] = "adaptive-%d" % seed
        result[0]["spec"]["max_staleness"]["prefetch_groups"] = 2
    return result


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("usage: gen_jobs.py FAMILY SEED")
    print(json.dumps(jobs(sys.argv[1], int(sys.argv[2])), indent=2))
