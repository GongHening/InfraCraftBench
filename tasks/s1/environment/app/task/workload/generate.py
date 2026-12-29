#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Generate development CSV only. This is NOT an importer for a real trace."""
import argparse
import csv
import hashlib
from pathlib import Path
import random


def key(index):
    return hashlib.sha256(f"harborstone-key-v1:{index}".encode()).digest()


def value(seed, index, version, size=16384):
    return hashlib.shake_256(f"harborstone-value-v1:{seed}:{index}:{version}".encode()).digest(size)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--seed", type=int, default=74119)
    parser.add_argument("--seconds", type=int, default=1800)
    parser.add_argument("--keys", type=int, default=9830400)
    args = parser.parse_args()
    if args.seconds <= 0 or args.keys < 5:
        parser.error("seconds > 0 and keys >= 5 required")
    rng = random.Random(args.seed)
    versions = {}
    with args.out.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("offset_us", "op", "key_index", "value_version"))
        for index in range(args.seconds * 200):
            limit = args.keys // 5 if rng.random() < .8 else args.keys
            k = rng.randrange(limit)
            op = "put" if index % 20 == 19 else "get"
            if op == "put":
                versions[k] = versions.get(k, 1) + 1
            writer.writerow((index * 5000, op, k, versions.get(k, 1)))


if __name__ == "__main__":
    main()
