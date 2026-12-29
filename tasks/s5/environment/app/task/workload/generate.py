#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Seeded generator for the synthetic WL-S5 workload (development use).

It writes a JSONL schedule with the structure described in WL-S5.json and offers the
`tw-content-v1` byte generator used for object contents.  The evaluator has its own load
client and the compact corpus described in spec.md section 4; nothing in a schedule
produced here should be hard-coded into the system under test.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
from pathlib import Path
import random
import struct

HERE = Path(__file__).resolve().parent
BLOCK = 65536


def content(label: str, size: int, offset: int = 0, length: int | None = None) -> bytes:
    """Bytes [offset, offset+length) of the object generated from `label` (tw-content-v1)."""
    if length is None:
        length = size - offset
    end = min(size, offset + length)
    if offset >= end:
        return b""
    out = bytearray()
    first, last = offset // BLOCK, (end - 1) // BLOCK
    prefix = label.encode()
    for block in range(first, last + 1):
        data = hashlib.shake_256(prefix + struct.pack(">Q", block)).digest(BLOCK)
        lo = offset - block * BLOCK if block == first else 0
        hi = end - block * BLOCK if block == last else BLOCK
        out += data[lo:hi]
    return bytes(out)


def _key(rng: random.Random, prefix: str, index: int) -> str:
    roll = rng.random()
    if roll < 0.005:
        return f"{prefix}{index:05d} space"
    if roll < 0.010:
        return f"{prefix}{index:05d}+plus"
    if roll < 0.015:
        return f"{prefix}{index:05d}-café"
    if roll < 0.020:
        return f"{prefix}{index:05d}-café"
    return f"{prefix}{index:05d}"


def _size(rng: random.Random, bounds) -> int:
    low, high = bounds
    # Log-uniform within each class keeps small and large members represented.
    return int(round(math.exp(rng.uniform(math.log(low), math.log(high)))))


def schedule(seed: int, scale: float = 1.0, foreground_end: float = 3300.0):
    spec = json.loads((HERE / "WL-S5.json").read_text())
    rng = random.Random(seed)
    preload = []
    populations = spec["populations"]
    cold = populations["cold"]
    count = max(1, int(cold["objects"] * scale))
    index = 0
    for cls in cold["classes"]:
        for _ in range(max(1, int(round(count * cls["fraction"])))):
            key = _key(rng, cold["key_prefix"], index)
            preload.append({"population": "cold", "class": cls["name"], "key": key,
                            "size": _size(rng, cls["size_bytes"])})
            index += 1
    for name in ("hot_small", "hot_multi"):
        population = populations[name]
        for i in range(max(1, int(population["objects"] * scale))):
            preload.append({"population": name, "key": _key(rng, population["key_prefix"], i),
                            "size": _size(rng, population["size_bytes"])})
    rng.shuffle(preload)
    spacing = 900.0 / max(1, len(preload))
    for i, item in enumerate(preload):
        item.update(t=round(i * spacing, 3), op="put", label=f"{seed}|{item['key']}|0")
        yield item
    verify = [p for p in preload if p["population"] == "cold"]
    verify = verify[: max(1, int(len(verify) * cold["verification_subset_fraction"]))]
    hot_small = [p for p in preload if p["population"] == "hot_small"]
    hot_multi = [p for p in preload if p["population"] == "hot_multi"]
    rates = spec["rates_per_s"]
    ingested = []
    put_seq = 0
    events = []
    for name, cfg in rates.items():
        t = 900.0
        rate = cfg["rate"] * max(scale, 0.05)
        while True:
            t += rng.expovariate(rate)
            if t >= foreground_end:
                break
            events.append((t, name))
    late = populations.get("late_cold")
    if late:
        start, end = late["written_s"]
        count = max(1, int(late["objects"] * scale))
        for i in range(count):
            events.append((start + (end - start) * i / count, "late_cold"))
    events.sort()
    for t, name in events:
        cfg = rates.get(name, {})
        row = {"t": round(t, 3), "class": name}
        if name == "late_cold":
            put_seq += 1
            key = _key(rng, late["key_prefix"], put_seq)
            row.update(op="put", key=key, size=_size(rng, late["size_bytes"]), label=f"{seed}|{key}|{put_seq}")
        elif name in ("put_small", "put_large"):
            put_seq += 1
            key = _key(rng, cfg["key_prefix"], put_seq)
            size = _size(rng, cfg["size_bytes"])
            ingested.append((t, key, size))
            row.update(op="put", key=key, size=size, label=f"{seed}|{key}|{put_seq}")
        elif name == "overwrite" and ingested:
            put_seq += 1
            _, key, _ = rng.choice(ingested)
            size = _size(rng, cfg["size_bytes"])
            row.update(op="put", key=key, size=size, label=f"{seed}|{key}|{put_seq}")
        elif name == "delete":
            old = [item for item in ingested if item[0] <= t - 120]
            if not old:
                continue
            ingested.remove(old[0])
            row.update(op="delete", key=old[0][1])
        elif name == "get_small" and hot_small:
            row.update(op="get", key=rng.choice(hot_small)["key"])
        elif name == "verify" and verify:
            target = rng.choice(verify)
            if rng.random() < 0.5:
                row.update(op="get", key=target["key"])
            else:
                length = min(target["size"], rng.randint(65536, 1048576))
                row.update(op="range", key=target["key"], offset=rng.randrange(0, max(1, target["size"] - length + 1)), length=length)
        elif name == "range":
            pick = rng.random()
            pool = hot_small if pick < 0.70 else hot_multi
            if pick >= 0.95 and ingested:
                _, key, size = rng.choice(ingested)
                target = {"key": key, "size": size}
            else:
                target = rng.choice(pool)
            length = min(target["size"], rng.randint(*cfg["length_bytes"]))
            row.update(op="range", key=target["key"], offset=rng.randrange(0, max(1, target["size"] - length + 1)), length=length)
        else:
            continue
        yield row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--scale", type=float, default=0.02, help="population scale; 1.0 is the full size of WL-S5.json")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    with args.out.open("w") as stream:
        for row in schedule(args.seed, args.scale):
            stream.write(json.dumps(row, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
