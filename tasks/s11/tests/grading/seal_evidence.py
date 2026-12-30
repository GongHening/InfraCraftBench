#!/usr/bin/env python3
"""Evaluator-private helper: write the signed bundle.json of an S11 evidence directory.

    python3 seal_evidence.py --dir EVIDENCE --key-file KEY --meta META.json

EVIDENCE holds runs/<plan>-<seed>.json and baselines/<seed>.json written by the driver. META.json
gives run_id, collector_version, source_sha256 and created_utc. Legacy captures also supply baseline_sha256. The helper hashes
every file, records which plan and seed it holds, and signs the manifest with HMAC-SHA256. It never
decides a check. Run it in the evaluator domain; the key must never reach the system under test.
"""
import argparse
import gzip
import hashlib
import hmac
import json
import sys
from pathlib import Path

from evidence import COLLECTOR, ORACLE_VERSION, SCHEMA, canonical, oracle_digest


def entry(directory: Path, path: Path) -> dict:
    raw = path.read_bytes()
    return {"file": path.relative_to(directory).as_posix(), "sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}


def read_capture(path: Path) -> dict:
    if path.suffix == ".gz":
        with gzip.open(path, "rt", encoding="utf-8") as reader:
            return json.load(reader)
    return json.loads(path.read_text())


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dir", type=Path, required=True)
    parser.add_argument("--key-file", type=Path, required=True)
    parser.add_argument("--meta", type=Path, required=True)
    args = parser.parse_args(argv)
    key = args.key_file.read_bytes()
    if len(key) < 32:
        parser.error("the key must hold at least 32 random bytes")
    meta = json.loads(args.meta.read_text())
    runs, baselines = [], []
    for path in sorted([*(args.dir / "runs").glob("*.json"), *(args.dir / "runs").glob("*.json.gz")]):
        head = read_capture(path)
        runs.append({"plan": head["plan"], "seed": head["seed"], **entry(args.dir, path)})
    for path in sorted([*(args.dir / "baselines").glob("*.json"), *(args.dir / "baselines").glob("*.json.gz")]):
        head = read_capture(path)
        baselines.append({"seed": head["seed"], **entry(args.dir, path)})
    payload = {"schema": SCHEMA, "collector": COLLECTOR, "collector_version": meta["collector_version"], "run_id": meta["run_id"],
               "source_sha256": meta["source_sha256"], "baseline_sha256": meta.get("baseline_sha256"),
               "oracle_sha256": oracle_digest(), "oracle_version": ORACLE_VERSION, "created_utc": meta["created_utc"],
               "runs": runs, "baselines": baselines}
    envelope = {"payload": payload, "hmac_sha256": hmac.new(key, canonical(payload), hashlib.sha256).hexdigest()}
    (args.dir / "bundle.json").write_bytes(canonical(envelope) + b"\n")
    print(json.dumps({"runs": len(runs), "baselines": len(baselines)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
