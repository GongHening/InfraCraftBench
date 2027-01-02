#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deterministic generator of the public S18 job submissions (synthetic)."""
from __future__ import annotations

import argparse
import json

TEMPLATES = {
    "clean": dict(world_size=4, interval=4, keep=10, actions=[]),
    "reshard": dict(world_size=4, interval=4, keep=10,
                    actions=[("resize", 3, "last_completed_step 5"), ("resize", 6, "last_completed_step 13")]),
    "kill_save": dict(world_size=4, interval=4, keep=10, actions=[]),
    "commit_crash": dict(world_size=6, interval=4, keep=10, actions=[("resize", 4, "second attempt")]),
    "kill_daemons": dict(world_size=4, interval=4, keep=10, actions=[]),
    "eio_retry": dict(world_size=6, interval=4, keep=10, actions=[]),
    "corrupt": dict(world_size=4, interval=6, keep=10, actions=[]),
    "truncate": dict(world_size=6, interval=6, keep=10, actions=[]),
    "resize_inflight": dict(world_size=4, interval=4, keep=10,
                            actions=[("resize", 6, "first write of checkpoint 7 on worker-0")]),
    "v1_import": dict(world_size=3, interval=4, keep=10, actions=[]),
    "retention": dict(world_size=6, interval=3, keep=2, actions=[]),
    "stripe_import": dict(world_size=3, interval=4, keep=10, actions=[("resize", 6, "last_completed_step 13")]),
    "stripe_fallback": dict(world_size=4, interval=6, keep=10, actions=[]),
    "large_state": dict(world_size=6, interval=12, keep=2, steps=12, rows=20, warmup=1,
                        actions=[("resize", 4, "last_completed_step 4")]),
}
IMPORTS = {
    "v1_import": ("osprey-ckpt-v1", "/shared/osprey/import/v1-{seed}/step-7"),
    "stripe_import": ("osprey-ckpt-v3", "/shared/osprey/import/v3-{seed}/step-00000007"),
}


def jobs(seed: int) -> list[dict]:
    result = []
    for kind, template in TEMPLATES.items():
        spec = {"name": "osprey-s18", "seed": seed, "max_steps": template.get("steps", 24),
                "world_size": template["world_size"],
                "model": {"memory_log2_rows": template.get("rows", 12),
                          "memory_warmup_steps": template.get("warmup", 2)},
                "checkpoint": {"interval_steps": template["interval"], "keep_last": template["keep"]}}
        if kind.startswith("stripe_"):
            spec["checkpoint"]["parity"] = "xor-v1"
        if kind in IMPORTS:
            name, path = IMPORTS[kind]
            spec["init_from"] = {"format": name, "path": path.format(seed=seed)}
        result.append({"kind": kind, "job": spec,
                       "actions": [{"action": a, "world_size": w, "trigger": t} for a, w, t in template["actions"]]})
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=1)
    args = parser.parse_args()
    print(json.dumps(jobs(args.seed), indent=2))


if __name__ == "__main__":
    main()
