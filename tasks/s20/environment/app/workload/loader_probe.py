#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable S20 loader probe (no training, no scoring verdicts).

Input (`--spec FILE`, JSON, format s20-loader-probe-v1):
  {"format": "s20-loader-probe-v1", "job": {...job file...}, "rank": r, "world_size": W,
   "initial_state": null | {...wren-loader-state-v2...}, "steps": n}

Output: one JSON object per line on stdout:
  {"event": "opened"}
  {"event": "restored", "state_sha256": hex} | {"event": "restore_error", "error": name, "message": text}
  {"event": "batch", "step": t, "accumulation": a, "sids": [...], "tokens_sha256": hex}  (t is relative)
  {"event": "state", "step": t, "state": {...}}  after every completed step
  {"event": "done"}
A restore error ends the probe without requesting any batch.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import torch

from state import canonical_json, rows_bytes


def emit(value: dict) -> None:
    print(json.dumps(value, separators=(",", ":"), allow_nan=False), flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--spec", type=Path, required=True)
    spec = json.loads(parser.parse_args().spec.read_text())
    if spec.get("format") != "s20-loader-probe-v1":
        raise SystemExit("unsupported probe spec")
    torch.set_num_threads(1)
    import wrenloader
    world_size = spec["world_size"]
    loader = wrenloader.open_loader(spec["job"], spec["rank"], world_size)
    emit({"event": "opened"})
    if spec.get("initial_state") is not None:
        try:
            loader.load_state_dict(spec["initial_state"])
        except Exception as error:  # the contract requires ValueError; report what happened
            emit({"event": "restore_error", "error": type(error).__name__, "message": str(error)[:500]})
            loader.close()
            emit({"event": "done"})
            return
        emit({"event": "restored", "state_sha256": hashlib.sha256(canonical_json(loader.state_dict())).hexdigest()})
    for step in range(spec["steps"]):
        for accumulation in range(8 // world_size):
            sids, x, y = loader.next_batch()
            if len(sids) != 4 or x.dtype != torch.int64 or tuple(x.shape) != (4, 128) or tuple(y.shape) != (4, 128):
                raise SystemExit("loader returned an invalid batch")
            if not torch.equal(x[:, 1:], y[:, :-1]):
                raise SystemExit("loader returned inconsistent rows")
            emit({"event": "batch", "step": step, "accumulation": accumulation, "sids": [int(s) for s in sids],
                  "tokens_sha256": hashlib.sha256(rows_bytes(x, y)).hexdigest()})
        emit({"event": "state", "step": step, "state": loader.state_dict()})
    loader.close()
    emit({"event": "done"})


if __name__ == "__main__":
    main()
