#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Create a small synthetic `rlprompts-v1` development fixture.

This is NOT the evaluation dataset. The evaluator provisions rlprompts-v1 from
the frozen F3 corpus and an F3-trained policy (task/interfaces/environment.md).
The fixture has random prompt tokens, generated reward rules and a randomly
initialized policy, which is enough to exercise the platform end to end.
`--policy-placeholder` writes non-loadable policy bytes for service-only tests.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import struct
import sys

WORKLOAD = Path(__file__).resolve().parents[1] / "workload"
sys.path.insert(0, str(WORKLOAD))
from prompts import PCG64, file_sha256  # noqa: E402

RULE_KINDS = ["ends_with_eos", "length_window", "include_any", "exclude_all", "no_repeat_ngram", "echo_prompt_tail"]


def pick(rng, values):
    return values[rng.bounded(len(values))]


def tokens(rng, count):
    return [1 + rng.bounded(4095) for _ in range(count)]


def make_rules(rng) -> list:
    """Deterministic rule set for one prompt (shared algorithm with the evaluator builder)."""
    kinds = list(RULE_KINDS)
    for i in range(len(kinds) - 1, 0, -1):
        j = rng.bounded(i + 1)
        kinds[i], kinds[j] = kinds[j], kinds[i]
    rules = []
    for kind in kinds[:2 + rng.bounded(3)]:
        if kind == "ends_with_eos":
            rules.append({"kind": kind, "points": pick(rng, [8, 12, 16])})
        elif kind == "length_window":
            low = 2 + rng.bounded(9)
            rules.append({"kind": kind, "min": low, "max": min(32, low + 2 + rng.bounded(15)), "points": pick(rng, [8, 12])})
        elif kind == "include_any":
            rules.append({"kind": kind, "tokens": sorted(set(tokens(rng, 3 + rng.bounded(4)))),
                          "points_each": pick(rng, [4, 8]), "cap": pick(rng, [16, 24])})
        elif kind == "exclude_all":
            rules.append({"kind": kind, "tokens": sorted(set(tokens(rng, 2 + rng.bounded(3)))), "penalty": pick(rng, [8, 16])})
        elif kind == "no_repeat_ngram":
            rules.append({"kind": kind, "n": pick(rng, [2, 3]), "penalty_each": 2, "cap": pick(rng, [8, 16])})
        else:
            rules.append({"kind": kind, "points": 4})
    return rules


def write_policy(path: Path, seed: int, placeholder: bool) -> str:
    if placeholder:
        data = b"placeholder: not a loadable policy (service-only fixture)\n"
        path.write_bytes(data)
        return hashlib.sha256(data).hexdigest()
    import torch
    from safetensors.torch import save_file
    from policy import Policy
    from state import tensor_digest
    torch.manual_seed(seed)
    model = Policy()
    for name, parameter in model.named_parameters():
        with torch.no_grad():
            if name.endswith("bias"):
                parameter.zero_()
            elif "norm" in name:
                parameter.fill_(1.0)
            else:
                parameter.normal_(0.0, 0.02)
    tensors = {name: tensor.detach().contiguous() for name, tensor in model.state_dict().items()}
    save_file(tensors, str(path))
    return tensor_digest(tensors)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--count", type=int, default=256)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--policy-placeholder", action="store_true")
    args = parser.parse_args()
    if not 16 <= args.count <= 65536:
        parser.error("--count must be 16..65536")
    args.out.mkdir(parents=True, exist_ok=False)
    rng = PCG64(args.seed)
    offsets, stream, rows = [0], bytearray(), []
    for prompt_id in range(args.count):
        values = tokens(rng, 8 + rng.bounded(57))
        stream += struct.pack("<%dH" % len(values), *values)
        offsets.append(offsets[-1] + len(values))
        rows.append(json.dumps({"prompt_id": prompt_id, "rules": make_rules(rng)}, sort_keys=True, separators=(",", ":")))
    (args.out / "prompts.bin").write_bytes(bytes(stream))
    (args.out / "index.bin").write_bytes(struct.pack("<%dQ" % len(offsets), *offsets))
    (args.out / "rules.jsonl").write_text("\n".join(rows) + "\n", encoding="utf-8")
    init_digest = write_policy(args.out / "init_policy.safetensors", args.seed, args.policy_placeholder)
    names = ("prompts.bin", "index.bin", "rules.jsonl", "init_policy.safetensors")
    manifest = {"format": "rlprompts-v1", "vocab_size": 4096, "eos_token_id": 0, "prompt_count": args.count,
                "init_param_sha256": init_digest, "files": {name: file_sha256(args.out / name) for name in names},
                "provenance": "synthetic development fixture (make_dev_dataset.py seed %d); not evaluation data" % args.seed}
    (args.out / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({"dataset": str(args.out), "manifest_sha256": file_sha256(args.out / "manifest.json")}))


if __name__ == "__main__":
    main()
