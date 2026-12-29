#!/usr/bin/env python3
"""Evaluator-only integrity seal for the S8 topology evidence bundle.

It signs observations collected by the external driver; it never creates
observations or verdicts. Run it in the evaluator's private domain only.
"""
import argparse
import hashlib
import hmac
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from common import canonical, schema_error  # noqa: E402
from harness import source_digest  # noqa: E402


def valid_trials(payload):
    """Split the trials into those that follow evidence.schema.json and the problems of the others."""
    kept, rejected = [], {}
    for trial in payload["trials"]:
        alone = {"payload": {**payload, "trials": [trial]}, "hmac_sha256": "0" * 64}
        try:
            canonical(trial)
            error = schema_error(alone, HERE / "evidence.schema.json")
        except ValueError as exc:
            error = exc
        if error is None:
            kept.append(trial)
        else:
            rejected[trial["case_id"]] = str(getattr(error, "message", error))[:300]
    return kept, rejected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--submission", type=Path, required=True)
    parser.add_argument("--payload", type=Path, required=True)
    parser.add_argument("--key-file", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    source = args.submission.resolve()
    for path in (args.payload, args.key_file, args.out):
        resolved = path.resolve()
        if resolved == source or source in resolved.parents:
            parser.error("evaluator artifacts cannot reside in the submission")
    key = args.key_file.read_bytes()
    if len(key) < 32:
        parser.error("the key must contain at least 32 random bytes")
    payload = json.loads(args.payload.read_text())
    if payload.get("schema") != "s8-evidence-v1" or payload.get("producer") != "isolated-evaluator":
        parser.error("wrong payload schema or producer")
    if payload.get("submission_sha256") != source_digest(source):
        parser.error("payload was collected for another source snapshot")
    payload["trials"], rejected = valid_trials(payload)
    for case_id, problem in rejected.items():
        print(f"{case_id} is left out: {problem}", file=sys.stderr)
    if not payload["trials"]:
        parser.error("no trial follows evidence.schema.json")
    signature = hmac.new(key, canonical(payload), hashlib.sha256).hexdigest()
    wrapper = {"payload": payload, "hmac_sha256": signature}
    args.out.write_text(json.dumps(wrapper, sort_keys=True, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
