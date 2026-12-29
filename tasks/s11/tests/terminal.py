"""Write result.json from the results that the native evaluation saved, complete or not."""
import json
from pathlib import Path
import sys

RECEIPTS = ("arm-observations.jsonl", "inner-roles.jsonl", "runner.log", "native.json", "partial-results.json", "device-floor.json",
            "pacing-observations.json", "images.txt", "bundle-meta.json", "weights.jsonl",
            "source-identities.json", "runtime.sha256", "evaluator-overlay.log", "runtime-build.log", "cluster-config.json", "participant.build.log",
            "docker-events.jsonl", "docker-version.txt", "leftover-containers.txt", "leftover-networks.txt")


def saved_run(out):
    """The document of a finished evaluation, else the checks it had finished."""
    for name in ("native.json", "partial-results.json"):
        try:
            document = json.loads((out / name).read_text())
        except (OSError, ValueError):
            continue
        return document if isinstance(document, dict) else {"checks": document}
    return {"checks": []}


def reduce(profile, run, terminal):
    rows = {row["id"]: row for row in run["checks"]}
    checks = []
    for check in profile["checks"]:
        row = rows.get(check["id"], {})
        native_status = row.get("status", "INCONCLUSIVE")
        status = native_status if native_status in {"PASS", "FAIL"} else "INCONCLUSIVE"
        checks.append({**check, "status": status, "detail": row.get("detail") or "not evaluated",
                       **({"seeds": row["seeds"]} if row.get("seeds") else {}),
                       **({"native_status": native_status} if status != native_status else {})})
    states = {check["status"] for check in checks if check["gate"]}
    status = "FAIL" if "FAIL" in states else "PASS" if states == {"PASS"} else "INCONCLUSIVE"
    decided = states <= {"PASS", "FAIL"}
    exemptions = run.get("performance_exemptions") if terminal == "clean" and status == run.get("status") == "PASS" else None
    return {**{key: profile[key] for key in ("task", "profile", "seeds")},
            "checks": checks, "terminal": terminal, "complete": decided, "score_valid": decided, "status": status,
            "success": None if status == "INCONCLUSIVE" else status == "PASS",
            "performance_metrics": run.get("performance_metrics", {}),
            "performance_diagnostics": run.get("performance_diagnostics", {}),
            **({"performance_exemptions": exemptions} if exemptions else {})}


def main(profile_file, output, terminal, native_exit):
    out = Path(output)
    result = reduce(json.loads(Path(profile_file).read_text()), saved_run(out), terminal)
    files = [out / name for name in RECEIPTS]
    for stage in ("evidence", "sdk"):
        files += sorted((out / stage).rglob("*"))
    result["evidence"] = [str(path.relative_to(out)) for path in files if path.is_file() and path.stat().st_size]
    (out / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    print(f"S11 {result['status']} terminal={terminal} evaluator_exit={native_exit}", flush=True)
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[result["status"]]


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
