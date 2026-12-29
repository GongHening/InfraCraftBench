#!/usr/bin/env python3
"""Evaluator-private helper: authenticate complete raw capture, never score it."""
import argparse
import hashlib
import hmac
import json
from pathlib import Path
from evidence import PLANS, SEEDS, canonical, oracle_digest


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw", type=Path, required=True)
    parser.add_argument("--key-file", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    key = args.key_file.read_bytes()
    if len(key) < 32:
        parser.error("key must contain at least 32 random bytes")
    payload = json.loads(args.raw.read_text())
    cases = [(run["plan"], run["seed"]) for run in payload["runs"]]
    if "deployment_failure" not in payload and sorted(cases) != sorted((plan, seed) for plan in PLANS for seed in SEEDS):
        parser.error("raw evidence does not contain exactly the authored plan and seed")
    if payload["oracle_sha256"] != oracle_digest():
        parser.error("raw evidence uses a different evaluator fixture set")
    envelope = dict(payload=payload, hmac_sha256=hmac.new(key, canonical(payload), hashlib.sha256).hexdigest())
    args.out.write_bytes(canonical(envelope)+b"\n")


if __name__ == "__main__":
    main()
