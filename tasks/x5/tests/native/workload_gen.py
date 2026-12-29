#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deterministic generator of the synthetic X5 workload (probe writes, markers, chains, chat and billing patterns).

The evaluator uses a byte-identical copy of this file with fixed seeds. Everything here is synthetic: there is
no recorded production trace behind any number. The pseudo-random stream is SHA-256 in counter mode so that any
language can reproduce it: block i of stream (seed, label) is SHA256(b"twl-wl-v1\\0" + seed as 8 bytes
big-endian + label + b"\\0" + i as 8 bytes big-endian).
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import sys

FORMAT = "twl-workload-v1"
TENANTS_GENERAL = ("alpha", "gamma")
ALIASES = ("prod-small", "prod-large", "prod-alpha")
PINNED = ("chat-small@1", "chat-large@1", "chat-alpha@1")
WORDS = (
    "harbor", "lantern", "meadow", "copper", "signal", "orbit", "granite", "willow", "ember", "tide", "falcon",
    "quartz", "cedar", "prairie", "glacier", "beacon", "saffron", "delta", "canyon", "aurora", "marble", "thistle",
    "comet", "juniper", "basalt", "lagoon", "zephyr", "ridge", "pylon", "nectar", "drift", "summit",
)
TOPICS = (
    "Summarise the maintenance window for the {a} cluster in two sentences.",
    "List three risks of moving the {a} service to the {b} region.",
    "Write a haiku about a {a} and a {b}.",
    "Explain replication lag to an operator who runs the {a} pipeline.",
    "Give a checklist for failing back the {a} store after a {b} outage.",
    "Translate the phrase '{a} over {b}' into plain technical English.",
    "Describe a {a} in exactly five words.",
    "What should a runbook say when the {a} region is unreachable?",
)


class Stream:
    """SHA-256 counter-mode pseudo-random stream, identical in every language."""

    def __init__(self, seed: int, label: str):
        if not 0 <= seed < 2 ** 64:
            raise ValueError("seed must be an unsigned 64-bit integer")
        self.prefix = b"twl-wl-v1\0" + seed.to_bytes(8, "big") + label.encode("utf-8") + b"\0"
        self.counter = 0
        self.buffer = b""

    def take(self, count: int) -> bytes:
        while len(self.buffer) < count:
            self.buffer += hashlib.sha256(self.prefix + self.counter.to_bytes(8, "big")).digest()
            self.counter += 1
        result, self.buffer = self.buffer[:count], self.buffer[count:]
        return result

    def u64(self) -> int:
        return int.from_bytes(self.take(8), "big")

    def below(self, bound: int) -> int:
        """Uniform integer in [0, bound) by rejection sampling."""
        if bound <= 0:
            raise ValueError("bound must be positive")
        limit = (2 ** 64 // bound) * bound
        while True:
            value = self.u64()
            if value < limit:
                return value % bound

    def unit(self) -> float:
        return (self.u64() >> 11) / float(2 ** 53)

    def choice(self, items):
        return items[self.below(len(items))]


def probe_key(case: str, writer: str, seq: int) -> str:
    return "probe/%s/%s/%08d" % (case, writer, seq)


def probe_payload(seed: int, writer: str, seq: int) -> bytes:
    stream = Stream(seed, "probe/%s/%d" % (writer, seq))
    size = 1024 + stream.below(63 * 1024 + 1)
    header = ("twl-probe %s %d\n" % (writer, seq)).encode("ascii")
    return header + stream.take(size - len(header))


def marker_key(case: str, seq: int) -> str:
    return "marker/%s/%08d" % (case, seq)


def marker_payload(seed: int, seq: int) -> bytes:
    header = ("twl-marker %d\n" % seq).encode("ascii")
    return header + Stream(seed, "marker/%d" % seq).take(1024 - len(header))


def chain(case: str, seed: int, index: int, length: int = 5) -> list[dict]:
    links = []
    for position in range(length):
        payload = ("twl-chain %d %d\n" % (index, position)).encode("ascii") + Stream(
            seed, "chain/%d/%d" % (index, position)).take(256)
        links.append({"key": "chain/%s/%05d/%d" % (case, index, position),
                      "sha256": hashlib.sha256(payload).hexdigest(),
                      "data_b64": base64.b64encode(payload).decode("ascii")})
    return links


def chat_request(seed: int, index: int, tenant: str | None = None) -> dict:
    stream = Stream(seed, "chat/%d" % index)
    tenant = tenant or stream.choice(TENANTS_GENERAL)
    pinned = stream.below(5) == 0
    model = stream.choice(PINNED) if pinned else stream.choice(ALIASES)
    text = stream.choice(TOPICS).format(a=stream.choice(WORDS), b=stream.choice(WORDS))
    temperature = 0 if stream.below(2) == 0 else 0.7
    body = {"model": model, "messages": [{"role": "user", "content": text}],
            "max_tokens": 8 + stream.below(57), "temperature": temperature,
            "seed": stream.below(2 ** 62)}
    request = {"tenant": tenant, "request_id": "r%d-%07d" % (seed % 100000, index), "body": body}
    if stream.below(10) < 7:
        request["idempotency_key"] = "k-%d-%07d-%s" % (seed % 100000, index, stream.take(6).hex())
    return request


def billing_pattern(seed: int, index: int) -> dict:
    """How the evaluator repeats a chat request: once, replay in the same region, or retry in the other region."""
    stream = Stream(seed, "billing/%d" % index)
    roll = stream.below(100)
    if roll < 70:
        return {"kind": "single"}
    if roll < 85:
        return {"kind": "replay-same-region", "delay_ms": 200 + stream.below(1800)}
    return {"kind": "retry-other-region", "delay_ms": 100 + stream.below(900)}


def quota_request(seed: int, tenant: str, index: int) -> dict:
    """Fixed-shape requests used to drive quota tenants; prompt plus max_tokens stays below 160 tokens."""
    stream = Stream(seed, "quota/%s/%d" % (tenant, index))
    text = "Quota probe %d: %s %s." % (index, stream.choice(WORDS), stream.choice(WORDS))
    return {"tenant": tenant, "request_id": "q%d-%s-%06d" % (seed % 100000, tenant, index),
            "idempotency_key": "qk-%d-%s-%06d" % (seed % 100000, tenant, index),
            "body": {"model": "prod-small", "messages": [{"role": "user", "content": text}],
                     "max_tokens": 64, "temperature": 0, "seed": index}}


def generate(kind: str, seed: int, count: int, case: str) -> list[dict]:
    rows = []
    for index in range(count):
        if kind == "probe":
            payload = probe_payload(seed, "routed", index)
            rows.append({"key": probe_key(case, "routed", index), "sha256": hashlib.sha256(payload).hexdigest(),
                         "bytes": len(payload)})
        elif kind == "marker":
            payload = marker_payload(seed, index)
            rows.append({"key": marker_key(case, index), "sha256": hashlib.sha256(payload).hexdigest()})
        elif kind == "chain":
            rows.append({"index": index, "links": chain(case, seed, index)})
        elif kind == "chat":
            rows.append(chat_request(seed, index))
        elif kind == "billing":
            rows.append(billing_pattern(seed, index))
        elif kind == "quota":
            rows.append(quota_request(seed, "beta", index))
        else:
            raise ValueError("unknown kind " + kind)
    return rows


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--kind", required=True, choices=["probe", "marker", "chain", "chat", "billing", "quota"])
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--case", default="dev")
    args = parser.parse_args(argv)
    for row in generate(args.kind, args.seed, args.count, args.case):
        sys.stdout.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
