"""Native offline checks and source-bound reduction of authenticated topology evidence."""
import hashlib
import hmac
import json
import os
from pathlib import Path
import sys
import time
import traceback
from types import SimpleNamespace

import grader
from local_score import evaluate_local
from common import PLANS, ROOT, SEEDS, canonical, evaluator_digest, sha256_file

MERGES = Path(os.environ["HALYARD_SIMTOK_MERGES"])
SOURCE = Path("/app")
OUT = Path("/capture")


def local(native, source_id, build_code):
    """Offline checks. A missing artifact fails the checks that use it, not the others."""
    target = SOURCE / ".halyard-build"
    absent = grader.missing_artifacts(target)
    status_file = json.loads((OUT / "status-file.json").read_text())["problem"]
    status = "PASS" if build_code == 0 and not absent and status_file is None else "FAIL"
    artifacts = {name: sha256_file(target / name) for name in grader.ARTIFACTS if (target / name).is_file()}
    (OUT / "build-receipt.json").write_text(json.dumps(
        dict(source_sha256=source_id, exit_code=build_code, artifacts=artifacts), indent=2) + "\n")
    native.record("S13-BLD-001", status, dict(exit_code=build_code, missing=absent, status_file=status_file),
                  {seed: (status, "clean offline build") for seed in SEEDS})
    if build_code:
        native.mark_pending("FAIL", "the offline build did not succeed")
        return
    env = grader.environment(OUT / "local-work")
    env.update(LD_LIBRARY_PATH=os.environ["LD_LIBRARY_PATH"], HALYARD_SIMTOK_MERGES=str(MERGES))
    evaluate_local(native, SOURCE, env, OUT, MERGES)


def trials(directory):
    """Captured runs, and the reason for each trial in which the submission did not deploy."""
    bundles, failed, errors = [], {}, {}
    if (directory / "trial-errors.json").is_file():
        errors = {row["trial"]: row for row in json.loads((directory / "trial-errors.json").read_text())}
    for plan in PLANS:
        for seed in SEEDS:
            ident = f"{plan}-{seed}"
            path = directory / ident / "run.json"
            if path.is_file():
                run = json.loads(path.read_text())
                down = directory / ident / "down.json"
                run["deployment"]["down"] = json.loads(down.read_text()) if down.is_file() else None
                bundles.append(run)
            elif errors.get(ident, {}).get("submission"):
                failed[plan, seed] = errors[ident]["detail"]
    return bundles, failed


def conclude(rows):
    """Overall status, whether every gate is decided, and the exit status of the adapter."""
    gates = [row["status"] for row in rows if row["gate"]]
    status = "FAIL" if "FAIL" in gates else "PASS" if all(state == "PASS" for state in gates) else "INCONCLUSIVE"
    return status, "INCONCLUSIVE" not in gates, {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[status]


def main():
    started = time.monotonic()
    source_id = grader.source_digest(SOURCE)
    checks = json.loads((ROOT / "checks.json").read_text())
    native = grader.Results(OUT, checks)
    if sys.argv[1] == "local":
        try:
            local(native, source_id, int(sys.argv[2]))
        finally:
            (OUT / "local.json").write_text(json.dumps(list(native.rows.values()), indent=2, default=str))
        return 0
    path = OUT / "local/local.json"
    for row in json.loads(path.read_text()) if path.is_file() else []:
        if row["detail"] != "not executed":
            native.rows[row["id"]] = row
            native.done.append(row["id"])
    bundles, failed = trials(OUT)
    hmac_key = Path("/evidence-key").read_bytes()
    path = OUT / "topology.evidence.json"
    payload = dict(schema="s13-raw-evidence-v1", collector="s13-topology-driver-v1",
                   oracle_version="simaccel-core/v0+simtok/v0", source_sha256=source_id,
                   evaluator_sha256=evaluator_digest(), run_id=sys.argv[2], runs=bundles)
    path.write_bytes(canonical(dict(payload=payload, hmac_sha256=hmac.new(hmac_key, canonical(payload),
                                                                          hashlib.sha256).hexdigest())) + b"\n")
    args = SimpleNamespace(topology_evidence=path, evidence_key_file=Path("/evidence-key"))
    try:
        grader.evaluate_evidence(native, args, source_id, MERGES, failed)
    except Exception:
        traceback.print_exc()  # The checks decided before keep their status.
    native.mark_pending("INCONCLUSIVE", "check not covered")
    grader.write_result(native, OUT, source_id, dict(build="done", local="done", evidence="done"), [], started)
    (OUT / "native-result.json").write_bytes((OUT / "result.json").read_bytes())
    summary = json.loads((OUT / "native-result.json").read_text())
    for row in summary["checks"]:
        if row["status"] not in ("PASS", "FAIL", "INCONCLUSIVE"):
            row["native_status"] = row["status"]
            row["status"] = "INCONCLUSIVE"
    status, complete, code = conclude(summary["checks"])
    profile = json.loads(Path(__file__).with_name("profile.json").read_text())["profile"]
    summary.update(profile=profile, seeds=list(SEEDS), status=status, complete=complete,
                   score_valid=status != "INCONCLUSIVE",
                   success={"PASS": True, "FAIL": False, "INCONCLUSIVE": None}[status])
    summary["evidence"] = ["native-result.json", "topology.evidence.json"]
    summary["evidence"].extend(name for name in ("local/local.json", "local/build-receipt.json", "trial-errors.json")
                               if (OUT / name).is_file())
    summary["evidence"].extend(f"{r['plan']}-{r['seed']}/observations.json" for r in bundles)
    (OUT / "result.json").write_text(json.dumps(summary, indent=2) + "\n")
    return code


if __name__ == "__main__":
    sys.exit(main())
