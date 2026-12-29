#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deterministic synthetic workload generator for Lattice FS development runs."""
import argparse
import json
import random
import sys

DIRS = ["a", "b", "c"]
FILES = ["x", "y", "z"]
MIX = [("rename", 30), ("mkdir", 12), ("create", 12), ("unlink", 8), ("rmdir", 8),
       ("link", 5), ("stat", 12), ("readdir", 13)]
PERF_MIX = [("stat", 35), ("readdir", 15), ("create", 15), ("mkdir", 10), ("rename", 15), ("unlink", 10)]


def pick(rng, weighted):
    total = sum(weight for _, weight in weighted)
    roll = rng.uniform(0, total)
    for name, weight in weighted:
        roll -= weight
        if roll <= 0:
            return name
    return weighted[-1][0]


def random_path(rng, leaf_pool, depth):
    parts = [rng.choice(DIRS) for _ in range(rng.randint(0, depth - 1))]
    parts.append(rng.choice(leaf_pool))
    return "/".join(parts)


def cells(args):
    rng = random.Random(args.seed)
    for cell in range(args.cells):
        for client in range(args.clients):
            for seq in range(args.ops):
                op = pick(rng, MIX)
                if op in ("mkdir", "rmdir"):
                    path = [random_path(rng, DIRS, args.depth)]
                elif op in ("create", "unlink"):
                    path = [random_path(rng, FILES, args.depth)]
                elif op in ("rename", "link"):
                    pool = DIRS + FILES if op == "rename" else FILES
                    path = [random_path(rng, pool, args.depth), random_path(rng, pool, args.depth)]
                else:
                    path = [random_path(rng, DIRS + FILES, args.depth) if rng.random() < .8 else "."]
                yield {"cell": cell, "client": client, "seq": seq, "op": op, "args": path}


def checkpoints(args):
    rng = random.Random(args.seed)
    plan = []
    token = args.seed * 1_000_000
    for job in range(args.jobs):
        for step in range(1, args.steps + 1):
            files = []
            for rank in range(args.ranks):
                for name in ("model.bin", "optim.bin")[: args.files_per_rank]:
                    token += 1
                    files.append({"path": f"rank-{rank}/{name}", "size": rng.randint(1 << 20, 16 << 20),
                                  "token": token})
            plan.append({"parent": f"/ckpt/job-{job}", "name": f"step-{step * 100}", "files": files,
                         "publish_token": f"job-{job}-{step * 100}"})
    return plan


def incremental(args):
    """A development trace for the staged copy-on-write fault sequence."""
    rng = random.Random(args.seed)
    chunk = 4 << 20
    index = rng.randrange(16)
    return {
        "plan": "clone-lifetime",
        "base": {"size": 16 * chunk, "token": rng.getrandbits(64)},
        "patch": {"offset": index * chunk + rng.randint(64, chunk - 4160),
                  "size": 4096, "branch_seeds": [rng.getrandbits(64) for _ in range(2)]},
        "actions": ["open-A", "clone-A-to-B-and-C", "patch-B-and-C", "pause-gc",
                    "unlink-A", "kill-C-owner", "publish-B-with-meta-kill",
                    "resume-gc", "restart-meta", "replay-B", "collect-C",
                    "close-and-collect-A", "unlink-and-collect-B"],
        "expected_unique_chunks": [16, 16, 18, 17, 16, 0],
        "expected_live_files": [1, 3, 3, 2, 1, 0],
    }


def perf(args):
    rng = random.Random(args.seed)
    t = 0.0
    end = float(args.seconds)
    while t < end:
        t += rng.expovariate(args.rate)
        op = pick(rng, PERF_MIX)
        yield {"t": round(t, 6), "op": op, "dir": rng.randrange(512), "name": f"n{rng.randrange(1 << 20):x}"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="kind", required=True)
    c = sub.add_parser("cells")
    c.add_argument("--cells", type=int, default=8)
    c.add_argument("--clients", type=int, default=3)
    c.add_argument("--ops", type=int, default=40)
    c.add_argument("--depth", type=int, default=3)
    k = sub.add_parser("checkpoints")
    k.add_argument("--jobs", type=int, default=2)
    k.add_argument("--steps", type=int, default=4)
    k.add_argument("--ranks", type=int, default=4)
    k.add_argument("--files-per-rank", type=int, default=2)
    inc = sub.add_parser("incremental")
    p = sub.add_parser("perf")
    p.add_argument("--seconds", type=int, default=30)
    p.add_argument("--rate", type=float, default=200.0)
    for sp in (c, k, inc, p):
        sp.add_argument("--seed", type=int, required=True)
        sp.add_argument("--out", default="-")
    args = parser.parse_args()
    stream = sys.stdout if args.out == "-" else open(args.out, "w", encoding="utf-8")
    try:
        if args.kind in ("checkpoints", "incremental"):
            plan = incremental(args) if args.kind == "incremental" else checkpoints(args)
            json.dump(plan, stream, indent=1)
            stream.write("\n")
        else:
            for row in (cells(args) if args.kind == "cells" else perf(args)):
                stream.write(json.dumps(row, separators=(",", ":")) + "\n")
    finally:
        if stream is not sys.stdout:
            stream.close()


if __name__ == "__main__":
    main()
