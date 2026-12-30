#!/usr/bin/env python3
"""Evaluator builder of the `rlprompts-v1` facility from frozen F3 assets (pure Python).

Inputs: the frozen F3 `corpus-v1` directory (eval split) and an F3-trained tiny GPT
state dict in safetensors format (float32, F3 TinyGPT names). Output: manifest.json,
prompts.bin, index.bin, rules.jsonl and init_policy.safetensors. Prompts are 8-64-token
windows of the eval split without token 0; rules follow the same generator as the
participant development fixture. The result is deterministic in (inputs, --seed).
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import struct
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "grading" / "oracle_workload"))
from prompts import PCG64, file_sha256  # noqa: E402

RULE_KINDS = ["ends_with_eos", "length_window", "include_any", "exclude_all", "no_repeat_ngram", "echo_prompt_tail"]


def expected_names():
    names = {"tokens.weight", "positions.weight", "norm.weight", "norm.bias", "head.weight"}
    for block in range(4):
        for part in ("norm1.weight", "norm1.bias", "norm2.weight", "norm2.bias", "attention.qkv.weight", "attention.qkv.bias",
                     "attention.projection.weight", "attention.projection.bias", "mlp.0.weight", "mlp.0.bias", "mlp.2.weight", "mlp.2.bias"):
            names.add("blocks.%d.%s" % (block, part))
    return names


def safetensors_digest(path: Path) -> str:
    """state.tensor_digest of a float32 safetensors file, computed without torch."""
    data = path.read_bytes()
    size = struct.unpack("<Q", data[:8])[0]
    header = json.loads(data[8:8 + size])
    header.pop("__metadata__", None)
    if set(header) != expected_names():
        raise SystemExit("policy tensor names differ from the F3 tiny GPT")
    digest = hashlib.sha256()
    base = 8 + size
    for name in sorted(header):
        entry = header[name]
        if entry["dtype"] != "F32":
            raise SystemExit("policy tensors must be float32: " + name)
        start, end = entry["data_offsets"]
        metadata = json.dumps({"name": name, "dtype": "torch.float32", "shape": entry["shape"]}, sort_keys=True, separators=(",", ":")).encode()
        payload = data[base + start:base + end]
        digest.update(struct.pack("<Q", len(metadata)) + metadata + struct.pack("<Q", len(payload)) + payload)
    return digest.hexdigest()


def pick(rng, values):
    return values[rng.bounded(len(values))]


def make_rules(rng) -> list:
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
            rules.append({"kind": kind, "tokens": sorted({1 + rng.bounded(4095) for _ in range(3 + rng.bounded(4))}),
                          "points_each": pick(rng, [4, 8]), "cap": pick(rng, [16, 24])})
        elif kind == "exclude_all":
            rules.append({"kind": kind, "tokens": sorted({1 + rng.bounded(4095) for _ in range(2 + rng.bounded(3))}), "penalty": pick(rng, [8, 16])})
        elif kind == "no_repeat_ngram":
            rules.append({"kind": kind, "n": pick(rng, [2, 3]), "penalty_each": 2, "cap": pick(rng, [8, 16])})
        else:
            rules.append({"kind": kind, "points": 4})
    return rules


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--corpus", type=Path, required=True, help="frozen F3 corpus-v1 directory")
    parser.add_argument("--policy", type=Path, required=True, help="F3-trained tiny GPT state dict (safetensors, float32)")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--count", type=int, default=8192)
    parser.add_argument("--seed", type=int, default=20261109)
    args = parser.parse_args()
    manifest = json.loads((args.corpus / "manifest.json").read_text())
    if manifest.get("format") != "corpus-v1" or file_sha256(args.corpus / "eval.bin") != manifest["files"]["eval.bin"]:
        raise SystemExit("corpus-v1 eval split missing or corrupted")
    tokens = (args.corpus / "eval.bin").read_bytes()
    total = len(tokens) // 2
    rng = PCG64(args.seed)
    offsets, stream, rows = [0], bytearray(), []
    attempts = 0
    while len(rows) < args.count:
        attempts += 1
        if attempts > args.count * 100:
            raise SystemExit("could not find enough EOS-free windows")
        length = 8 + rng.bounded(57)
        start = rng.bounded(total - length)
        window = struct.unpack("<%dH" % length, tokens[2 * start:2 * (start + length)])
        if 0 in window or max(window) >= 4096:
            continue
        stream += struct.pack("<%dH" % length, *window)
        offsets.append(offsets[-1] + length)
        rows.append(json.dumps({"prompt_id": len(rows), "rules": make_rules(rng)}, sort_keys=True, separators=(",", ":")))
    args.out.mkdir(parents=True, exist_ok=False)
    (args.out / "prompts.bin").write_bytes(bytes(stream))
    (args.out / "index.bin").write_bytes(struct.pack("<%dQ" % len(offsets), *offsets))
    (args.out / "rules.jsonl").write_text("\n".join(rows) + "\n", encoding="utf-8")
    shutil.copyfile(args.policy, args.out / "init_policy.safetensors")
    names = ("prompts.bin", "index.bin", "rules.jsonl", "init_policy.safetensors")
    result = {"format": "rlprompts-v1", "vocab_size": 4096, "eos_token_id": 0, "prompt_count": args.count,
              "init_param_sha256": safetensors_digest(args.out / "init_policy.safetensors"),
              "files": {name: file_sha256(args.out / name) for name in names},
              "provenance": "corpus-v1 eval windows (corpus manifest %s), policy %s, seed %d" % (
                  file_sha256(args.corpus / "manifest.json"), file_sha256(args.policy), args.seed)}
    (args.out / "manifest.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({"manifest_sha256": file_sha256(args.out / "manifest.json"), "init_param_sha256": result["init_param_sha256"]}))


if __name__ == "__main__":
    main()
