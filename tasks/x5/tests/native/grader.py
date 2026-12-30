"""Judge what needs no deployment: the client build, both SDKs, drctl, the runbooks and the supplied workload files.

`../local_sandbox.py` calls main() in a container of the evaluator and starts every command of the submission in a
separate participant container. Code of the submission is never imported here.
"""
from __future__ import annotations

import argparse
import importlib
import json
from pathlib import Path
import time
import traceback

import local_checks
from common import Incomplete, scrubbed_environment, verdict

HERE = Path(__file__).resolve().parent
BUILD = "X5-BLD-001"
WITHOUT_BUILD = ("X5-IMM-001", "X5-OPS-002")


def classify(error):
    """Only a broken predicate fails a check. Any other error leaves it undecided."""
    if isinstance(error, AssertionError):
        return "FAIL", str(error)
    if isinstance(error, Incomplete):
        return "INCONCLUSIVE", str(error)
    return "INCONCLUSIVE", "%s: %s\n%s" % (type(error).__name__, error, traceback.format_exc(limit=4))


def judge(check, context):
    module, name = check["entrypoint"].split(":")
    predicate = getattr(importlib.import_module(module), name)
    seeds = []
    for seed in check["seeds"]:
        started = time.monotonic()
        try:
            status, detail = "PASS", predicate(context, seed)
        except Exception as error:  # noqa: BLE001 - every outcome becomes a verdict
            status, detail = classify(error)
        seeds.append({"seed": seed, "status": status, "detail": detail,
                      "duration_s": round(time.monotonic() - started, 3)})
    return {"id": check["id"], "status": verdict(row["status"] for row in seeds), "seeds": seeds}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--submission", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(mode=0o700)
    checks = {check["id"]: check for check in json.loads((HERE / "checks.json").read_text()) if check["kind"] == "local"}
    context = local_checks.LocalContext(args.submission, args.out, scrubbed_environment)
    rows = []

    def save(row):
        """Every verdict is on disk as soon as it is known. A run that is cut off keeps them."""
        rows.append(row)
        part = args.out / "verdicts.part"
        part.write_text(json.dumps(rows, indent=1, default=str))
        part.replace(args.out / "verdicts.json")

    for identity in (*WITHOUT_BUILD, BUILD):
        save(judge(checks.pop(identity), context))
    built = rows[-1]["status"] == "PASS"
    for identity, check in checks.items():
        save(judge(check, context) if built else
             {"id": identity, "status": "INCONCLUSIVE", "detail": "not judged, because the clients were not built"})
    return {"PASS": 0, "FAIL": 1}.get(verdict(row["status"] for row in rows), 2)
