#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable S20 fallback-tokenizer probe (no scoring verdicts).

Input (`--vectors FILE`): JSON lines {"id": str, "input_hex": hex}.
Output: {"event": "tokenizer", "vocab_sha256": hex, "normalization": str}, then per vector
{"id", "normalized_hex", "tokens"} or {"id", "error"}, then {"event": "done"}.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path


def emit(value: dict) -> None:
    print(json.dumps(value, separators=(",", ":"), allow_nan=False), flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--vectors", type=Path, required=True)
    parser.add_argument("--dataset", default="/datasets/wren-corpus-v1")
    args = parser.parse_args()
    from wrenloader.fallback import Tokenizer
    tokenizer = Tokenizer.from_dataset(args.dataset)
    emit({"event": "tokenizer", "vocab_sha256": tokenizer.vocab_sha256, "normalization": tokenizer.normalization})
    for line in args.vectors.read_text().splitlines():
        if not line.strip():
            continue
        vector = json.loads(line)
        raw = bytes.fromhex(vector["input_hex"])
        try:
            normalized = tokenizer.normalize(raw)
            tokens = [int(t) for t in tokenizer.encode(raw)]
            emit({"id": vector["id"], "normalized_hex": bytes(normalized).hex(), "tokens": tokens})
        except Exception as error:
            emit({"id": vector["id"], "error": type(error).__name__ + ": " + str(error)[:300]})
    emit({"event": "done"})


if __name__ == "__main__":
    main()
