#!/usr/bin/env python3
"""X5 evaluator helper: expected SimAccel outputs for a batch of requests under the run's private salt.

Imports the evaluator-provisioned SimAccel oracle package from --simaccel-tree (the frozen
infrastructure/simaccel tree, verified against the runtime lock by grader.py) and runs it in this separate
process. Input: JSON list of {"release","adapter","body"}. Output: JSON list of
{"prompt_tokens","tokens","text","completion_tokens","finish_reason"} in the same order.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", required=True)
    parser.add_argument("--simaccel-lib", required=True)
    parser.add_argument("--simtok-lib", required=True)
    parser.add_argument("--salt-file", required=True)
    parser.add_argument("--simaccel-tree", required=True)
    args = parser.parse_args()
    tree = Path(args.simaccel_tree)
    os.environ["SIMTOK_LIB"] = args.simtok_lib
    os.environ["SIMACCEL_SIMTOK_DIR"] = str(tree / "simtok" / "python")
    sys.path.insert(0, str(tree / "oracle"))
    from simaccel_oracle.oracle import Oracle
    salt = Path(args.salt_file).read_bytes()
    if len(salt) != 16 or not any(salt):
        print("invalid evaluator run salt", file=sys.stderr)
        return 2
    vocab = str(tree / "simtok" / "vocab" / "simtok-v0.merges")
    oracles = {}
    results = []
    try:
        for item in json.loads(Path(args.batch).read_text()):
            release, adapter, body = item["release"], item["adapter"], item["body"]
            key = (release, adapter)
            if key not in oracles:
                lora = version = None
                if adapter:
                    lora, _, version = adapter.rpartition("-")
                oracles[key] = Oracle(release, salt, vocab_path=vocab, lib_path=args.simaccel_lib,
                                      lora=lora, lora_version=version)
            output = oracles[key].run(messages=body["messages"], temperature=body.get("temperature", 0),
                                      top_p=body.get("top_p", 1), seed=body.get("seed", 0),
                                      max_tokens=body.get("max_tokens", 256), stop=body.get("stop") or ())
            results.append({"prompt_tokens": output["prompt_tokens"], "tokens": list(output["tokens"]),
                            "text": output["text"], "completion_tokens": output["completion_tokens"],
                            "finish_reason": output["finish_reason"]})
    finally:
        for oracle in oracles.values():
            oracle.close()
    sys.stdout.write(json.dumps(results))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
