#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Regenerate the reference vectors of task/workload from the immutable pure-Python modules.

The vectors are synthetic. Running this script must reproduce the committed JSON files
byte for byte; tests/test_vectors.py checks the workload against them.
"""
from __future__ import annotations

import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "codebase" / "workload"))
sys.path.insert(0, str(HERE.parents[1] / "codebase" / "tools"))
import prompts  # noqa: E402
import reward  # noqa: E402
import sampler  # noqa: E402
from make_dev_dataset import make_rules  # noqa: E402


def dump(name, value):
    (HERE / name).write_text(json.dumps(value, indent=1, sort_keys=True) + "\n", encoding="utf-8")


def main():
    rng = prompts.PCG64(20261109)
    cases = []
    for index in range(48):
        prompt = [1 + rng.bounded(4095) for _ in range(8 + rng.bounded(57))]
        length = 1 + rng.bounded(32)
        completion = [rng.bounded(64) + 1 for _ in range(length)]
        if index % 3 == 0 and length < 32:
            completion[-1] = 0
        rules = make_rules(rng)
        if index % 4 == 1:
            rules.append({"kind": "include_any", "tokens": sorted(set(completion[:3]) - {0}) or [1], "points_each": 8, "cap": 24})
        result = reward.reward(prompt, completion, rules)
        cases.append({"prompt_tokens": prompt, "completion_tokens": completion, "rules": rules, **result})
    dump("reward-vectors.json", {"format": "x3-reward-vectors-v1", "synthetic": True, "cases": cases})
    keys = []
    for seed, prompt_id, version, index in [(0, 0, 0, 0), (13, 5, 9007199254740993, 3), ((1 << 63) - 1, (1 << 32) - 1, (1 << 63) - 1, (1 << 32) - 1),
                                            (29, 1234, 1 << 40, 7), (71, 8191, 9223372036854775743, 0)]:
        key = sampler.sample_key(seed, prompt_id, version, index)
        keys.append({"seed": seed, "prompt_id": prompt_id, "version": version, "sample_index": index, "sample_key": key,
                     "uniform": [sampler.uniform(key, step).hex() for step in (0, 1, 31)]})
    choices = [{"probabilities": p, "u": u.hex(), "index": sampler.choose(p, u)}
               for p, u in [([0.25, 0.25, 0.5], 0.5), ([0.0, 1.0, 0.0], 0.999999), ([0.1, 0.0, 0.9], 0.1), ([0.5, 0.5], 0.0)]]
    dump("sampler-vectors.json", {"format": "x3-sampler-vectors-v1", "synthetic": True, "keys": keys, "choices": choices,
                                  "note": "uniform and u are float.hex() strings"})
    streams = []
    for seed, count in [(13, 97), (29, 8192), (71, 1024)]:
        stream = prompts.PromptStream(seed, count)
        positions = [0, 1, 2, count - 1, count, count + 5, 7 * count + 3]
        streams.append({"seed": seed, "count": count, "positions": positions, "prompt_ids": [stream.prompt_at(p) for p in positions]})
    dump("stream-vectors.json", {"format": "x3-stream-vectors-v1", "synthetic": True, "streams": streams})


if __name__ == "__main__":
    main()
