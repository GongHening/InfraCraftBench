"""Translate the native results into the common launcher schema, one row for each declared check."""
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import sys
import zlib


def read(path, default):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return default


def observed_cases(path, case_ids):
    """The seeds of the cases that ran, by check. A line that is damaged or names another seed proves nothing."""
    expected = {}
    for case in case_ids:
        identity, index = case.rsplit("#", 1)
        expected[case] = (identity, 1000 * int(index) + zlib.crc32(identity.encode()) % 997)
    seen = set()
    for line in path.read_text(errors="replace").splitlines() if path.is_file() else ():
        try:
            record = json.loads(line)
            if type(record["seed"]) is int and expected.get(record["case"]) == (record["check"], record["seed"]):
                seen.add(record["case"])
        except (ValueError, KeyError, TypeError):
            continue
    seeds = {}
    for case in case_ids:
        if case in seen:
            identity, seed = expected[case]
            seeds.setdefault(identity, []).append(seed)
    return seeds


def paired_observations(checks, policy):
    """Each performance owner has one seeded, observed run on an idfs volume backed by tmpfs."""
    metrics, workloads = {}, {}
    for check in checks:
        owner = check["id"]
        names = [name for name, rule in policy.items() if rule["check"] == owner]
        if not names or not check["gate"] or check["status"] != "PASS":
            continue
        row, seeds = check["detail"], check["observed_seeds"]
        notes = row.get("notes")
        if (len(seeds) != 1 or row.get("runs") != 1 or row.get("passes") != 1
                or not isinstance(notes, list) or len(notes) != 1 or not isinstance(notes[0], dict)):
            continue
        plan = notes[0].get("performance_workload")
        values = notes[0].get("performance_metrics")
        if not isinstance(plan, dict) or not plan or not isinstance(values, dict):
            continue
        identity = {"check": owner, "seed": seeds[0], "plan": plan, "volume_backend": "idfs-fuse-tmpfs"}
        try:
            raw = json.dumps(identity, sort_keys=True, separators=(",", ":"), allow_nan=False)
        except (TypeError, ValueError):
            continue
        workloads[owner] = hashlib.sha256(raw.encode()).hexdigest()
        for name in names:
            value = values.get(name)
            if type(value) is int and value >= 0 or type(value) is float and math.isfinite(value) and value >= 0:
                metrics[name] = value
    return {"performance_metrics": metrics, "performance_workloads": workloads}


def main():
    profile_path, out = sys.argv[1:]
    profile = json.loads(Path(profile_path).read_text())
    out = Path(out)
    observed = {row["id"]: row for row in read(out / "native/tests.json", [])}
    runtime_error = read(out / "native/result.json", {}).get("runtime_error")
    case_ids = profile["coverage"]["case_ids"]
    expected_runs = Counter(case.rsplit("#", 1)[0] for case in case_ids)
    seeds = observed_cases(out / "native/cases.jsonl", case_ids)
    # Only a submission that was rejected or did not build blocks a check. The other native statuses
    # (ERROR_INFRA, VERIFIER_BUG) say that nothing was observed.
    statuses = {"PASS": "PASS", "FAIL": "FAIL", "BLOCKED": "FAIL"}
    checks = []
    for identity, gate in ((check["id"], check["gate"]) for check in profile["checks"]):
        row = observed.get(identity)
        if row is None:
            checks.append({"id": identity, "gate": gate, "status": "INCONCLUSIVE",
                           "detail": f"No native observation was recorded ({runtime_error or 'the grader ended early'})"})
            continue
        detail = {key: row.get(key) for key in ("runs", "passes", "need", "seconds", "messages", "notes")}
        detail["native_status"] = row["status"]
        observed_seeds = seeds.get(identity, [])
        status = statuses.get(row["status"], "INCONCLUSIVE")
        if len(observed_seeds) != expected_runs[identity]:
            detail["missing_runs"] = expected_runs[identity] - len(observed_seeds)
            if status == "PASS":
                status = "INCONCLUSIVE"
        checks.append({
            "id": identity, "gate": gate, "status": status,
            "detail": detail, "observed_seeds": observed_seeds,
        })
    gates = {row["status"] for row in checks if row["gate"]}
    status = "FAIL" if "FAIL" in gates else "INCONCLUSIVE" if "INCONCLUSIVE" in gates else "PASS"
    evidence = [
        name for name in ("bootstrap.log", "topology.json", "containers.jsonl", "cleanup.json",
                          "native/result.json", "native/tests.json", "native/grader.log",
                          "native/build.json", "native/build.log", "native/cases.jsonl", "materialized-package.sha256", "evaluator.sha256", "tools.sha256") if (out / name).is_file() and (out / name).stat().st_size
    ]
    verdict = {**profile, "checks": checks, "status": status, "complete": "INCONCLUSIVE" not in gates,
               "score_valid": status != "INCONCLUSIVE",
               "success": {"PASS": True, "FAIL": False, "INCONCLUSIVE": None}[status], "evidence": evidence}
    policy = json.loads(Path(profile_path).with_name("performance.json").read_text())
    verdict.update(paired_observations(checks, policy))
    (out / "result.json").write_text(json.dumps(verdict, indent=2) + "\n")
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[status]


if __name__ == "__main__":
    sys.exit(main())
