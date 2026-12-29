#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Synthetic, versioned arrivals; pure generation, no requests or sleeps."""
import argparse
import json
import random

SEEDS = (82021,)


def arrivals(seed, burst=36):
    rng = random.Random(seed)
    index = 0
    for begin, end, rate in ((0, 120, 12), (120, 240, burst), (240, 600, 12)):
        for offset in range((end-begin)*rate):
            at = begin*1000 + offset*1000/rate
            client = index % 2
            kind = "interactive" if index % 5 else "batch"
            prompt = " ".join(rng.choice(("tensor", "queue", "latency", "cache", "route", "token", "cluster", "request")) for _ in range(192))
            yield dict(id=f"s2-{seed}-{index}", client=f"client-{client}", sdk=("python", "typescript")[client],
                       tenant=("bench", "acme")[client], key=f"s2:{seed}:{index}", model="sim-7b-v1", traffic_class=kind,
                       at_ms=at, timeout_ms=10000,
                       body=dict(model="sim-7b-v1", messages=[dict(role="user",content=prompt)], max_tokens=256,
                                 temperature=0, top_p=1, seed=rng.randrange(1,2**31), stream=True,
                                 stream_options=dict(include_usage=True)))
            index += 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, choices=SEEDS, required=True)
    parser.add_argument("--burst", type=int, choices=(36, 60), default=36)
    for row in arrivals(**vars(parser.parse_args())):
        print(json.dumps(row, separators=(",", ":")))
