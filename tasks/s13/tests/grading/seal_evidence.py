#!/usr/bin/env python3
"""Evaluator-private helper: seal a complete raw capture with the evaluator's HMAC key. Never scores it.

python3 seal_evidence.py --raw payload.json --key-file KEY --out evidence.json

The payload must already carry every channel and its channel_seals; this tool
only refuses payloads whose seals do not match and signs the canonical serialization.
"""
import argparse
import hashlib
import hmac
import json
from pathlib import Path

from common import canonical, evaluator_digest
from evidence import CHANNELS


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--raw", type=Path, required=True)
    parser.add_argument("--key-file", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    key = args.key_file.read_bytes()
    if len(key) < 32:
        parser.error("the key must contain at least 32 random bytes")
    payload = json.loads(args.raw.read_text())
    if payload.get("evaluator_sha256") != evaluator_digest():
        parser.error("payload was collected with other evaluator inputs")
    for run in payload.get("runs", []):
        for name in CHANNELS:
            seal = run["channel_seals"][name]
            if seal["records"] != len(run[name]) or seal["sha256"] != hashlib.sha256(canonical(run[name])).hexdigest():
                parser.error("channel %s of %s/%s does not match its seal" % (name, run.get("plan"), run.get("seed")))
    envelope = {"payload": payload, "hmac_sha256": hmac.new(key, canonical(payload), hashlib.sha256).hexdigest()}
    args.out.write_bytes(canonical(envelope) + b"\n")


if __name__ == "__main__":
    main()
