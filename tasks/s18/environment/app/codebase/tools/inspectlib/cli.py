# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Command implementations for osprey-inspect.

  show DIR      summary of a checkpoint (JSON on stdout)
  verify DIR    check file size and SHA-256 against the manifest
  diff A B      compare the flat parameter digests of two checkpoints
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import sys

from .layout import flat_layout
from .v1format import CheckpointError, V1Checkpoint

STATS_LIMIT = 1 << 20


def _stats(checkpoint: V1Checkpoint, name: str) -> dict:
    values = checkpoint.values(name, limit=STATS_LIMIT)
    finite = [v for v in values if math.isfinite(v)]
    return {"sampled": len(values), "nonfinite": len(values) - len(finite),
            "min": min(finite) if finite else None, "max": max(finite) if finite else None,
            "rms": math.sqrt(sum(v * v for v in finite) / len(finite)) if finite else None}


def _flat_digest(checkpoint: V1Checkpoint) -> str:
    names = [entry["name"] for entry in checkpoint.index["tensors"] if entry["name"].startswith("model/")]
    shapes = [(name, checkpoint.tensors[name]["shape"]) for name in names]
    entries, total = flat_layout(shapes)
    digest = hashlib.sha256()
    position = 0
    for name, offset, numel in entries:
        digest.update(b"\0" * 4 * (offset - position))
        digest.update(checkpoint.read(name))
        position = offset + numel
    digest.update(b"\0" * 4 * (total - position))
    return digest.hexdigest()


def show(args) -> int:
    checkpoint = V1Checkpoint(args.directory)
    meta = checkpoint.meta
    report = {"format": checkpoint.manifest["format"], "job_id": meta.get("job_id"),
              "step": checkpoint.step, "world_size": checkpoint.world_size,
              "compacted_moments": bool(checkpoint.flags & 1),
              "tensors": len(checkpoint.tensors), "payload_bytes": checkpoint.payload_bytes,
              "flat_param_sha256": _flat_digest(checkpoint)}
    if args.stats:
        report["stats"] = {name: _stats(checkpoint, name) for name in sorted(checkpoint.tensors)
                           if not name.endswith("/step")}
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


def verify(args) -> int:
    checkpoint = V1Checkpoint(args.directory)
    problems = checkpoint.verify()
    print(json.dumps({"valid": not problems, "problems": problems}, sort_keys=True))
    return 0 if not problems else 1


def diff(args) -> int:
    left, right = V1Checkpoint(args.left), V1Checkpoint(args.right)
    a, b = _flat_digest(left), _flat_digest(right)
    print(json.dumps({"equal": a == b, "left": a, "right": b}, sort_keys=True))
    return 0 if a == b else 1


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="osprey-inspect")
    commands = parser.add_subparsers(dest="command", required=True)
    p = commands.add_parser("show")
    p.add_argument("directory")
    p.add_argument("--stats", action="store_true")
    p.set_defaults(handler=show)
    p = commands.add_parser("verify")
    p.add_argument("directory")
    p.set_defaults(handler=verify)
    p = commands.add_parser("diff")
    p.add_argument("left")
    p.add_argument("right")
    p.set_defaults(handler=diff)
    args = parser.parse_args(argv)
    try:
        return args.handler(args)
    except (CheckpointError, OSError, KeyError, ValueError) as error:
        print(json.dumps({"error": str(error)}), file=sys.stderr)
        return 1
