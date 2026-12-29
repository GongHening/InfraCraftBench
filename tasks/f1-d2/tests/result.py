"""Write the adapter's result.json from the verdicts the evaluator left in native/tests.json.

    result.py PROFILE OUT

The evaluator saves that file after every check, so this also works for an evaluator that did not reach its
end. The exit status is that of the adapter: 0 for PASS, 1 for FAIL, 2 for INCONCLUSIVE.
"""
import hashlib
import json
import math
from pathlib import Path
import sys

EVIDENCE = ("native/result.json", "native/tests.json", "native/grader.log", "native/build.log", "containers.jsonl",
            "driver.log", "images.jsonl", "cleanup.log", "kit.sha256", "paired-tools.sha256", "evaluator-port-range.txt",
            "volume-backend.txt", "native-check-observations.jsonl")
# BLOCKED: the submission was not accepted or not built, so there was nothing to check.
VERDICTS = {"PASS": "PASS", "FAIL": "FAIL", "BLOCKED": "FAIL"}


def result(profile, rows):
    observed = {row["id"]: row for row in rows}
    checks = []
    for declared in profile["checks"]:
        row = observed.get(declared["id"])
        checks.append({**declared, "status": VERDICTS.get(row["status"], "INCONCLUSIVE") if row else "INCONCLUSIVE",
                       "detail": row or "The evaluator ended before this check."})
    gates = {row["status"] for row in checks if row["gate"]}
    status = "FAIL" if "FAIL" in gates else "PASS" if gates == {"PASS"} else "INCONCLUSIVE"
    return {"task": profile["task"], "profile": profile["profile"], "seeds": profile["seeds"], "checks": checks,
            "status": status, "complete": "INCONCLUSIVE" not in gates, "score_valid": status != "INCONCLUSIVE",
            "success": {"PASS": True, "FAIL": False}.get(status)}


def paired_observations(doc, policy, volume_backend=None):
    """Collect the single trusted run of each passing owner, even after other checks failed."""
    metrics, workloads = {}, {}
    for check in doc["checks"]:
        owner, row = check["id"], check["detail"]
        names = {key for key, rule in policy.items() if rule["check"] == owner}
        if not names or not check["gate"] or check["status"] != "PASS":
            continue
        notes, runs = row.get("notes", []), row.get("observed_runs", [])
        if len(notes) != 1 or len(runs) != 1 or row.get("missing_seeds"):
            continue
        run = runs[0]
        seed = run.get("seed")
        if (run.get("case") != owner + "/run-1" or run.get("status") != "PASS"
                or type(seed) is not int or seed not in doc["seeds"]):
            continue
        plan = notes[0].get("performance_workload")
        values = notes[0].get("performance_metrics")
        if not isinstance(plan, dict) or not plan or not isinstance(values, dict):
            continue
        identity = {"check": owner, "seed": seed, "plan": plan}
        if doc["task"] == "F1-D3":
            # stat(1) reports ext4 as ext2/ext3. Never include the random mount path.
            if volume_backend not in ("tmpfs", "ext2/ext3"):
                continue
            identity["volume_backend"] = volume_backend
        try:
            raw = json.dumps(identity, sort_keys=True, separators=(",", ":"), allow_nan=False)
        except (ValueError, TypeError):
            continue
        workloads[owner] = hashlib.sha256(raw.encode()).hexdigest()
        for key in sorted(names):
            value = values.get(key)
            if type(value) is int and value >= 0 or type(value) is float and math.isfinite(value) and value >= 0:
                metrics[key] = value
    # Missing measurements stay absent for the supervisor's per-owner decision.
    return {"performance_metrics": metrics, "performance_workloads": workloads}


def main(profile, out):
    tests = out / "native/tests.json"
    doc = result(json.loads(profile.read_text()), json.loads(tests.read_text()) if tests.exists() else [])
    policy = json.loads(profile.with_name("performance.json").read_text())
    backend = out / "volume-backend.txt"
    doc.update(paired_observations(doc, policy, backend.read_text().strip() if backend.exists() else None))
    doc["evidence"] = [name for name in EVIDENCE if (out / name).is_file() and (out / name).stat().st_size]
    (out / "result.json").write_text(json.dumps(doc, indent=2) + "\n")
    return ("PASS", "FAIL", "INCONCLUSIVE").index(doc["status"])


if __name__ == "__main__":
    raise SystemExit(main(Path(sys.argv[1]), Path(sys.argv[2])))
