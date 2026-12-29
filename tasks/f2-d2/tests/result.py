"""Write result.json from the evaluator's ledger.

It runs after the evaluator has ended, however it ended: the ledger native/tests.json is rewritten after
every check, so the checks that were judged keep their verdicts.
"""
import json
from pathlib import Path
import sys

from cbtools.grader.f2.paired import result_fields

POLICY = json.loads(Path(__file__).with_name("performance.json").read_text())

EVIDENCE = ("native/result.json", "native/tests.json", "native/grader.log", "native/build.log",
            "native-check-observations.jsonl", "containers.jsonl", "driver.log", "images.jsonl",
            "cleanup.log", "kit.sha256")
# BLOCKED: the submission did not build or its tree breaks a rule, so the check could not run.
VERDICTS = {"PASS": "PASS", "FAIL": "FAIL", "BLOCKED": "FAIL"}
EXIT = {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}


def build(profile, out):
    """The result document of the run in `out`, one row per declared check."""
    try:
        ledger = {row["id"]: row for row in json.loads((out / "native/tests.json").read_text())}
    except (OSError, ValueError):
        ledger = {}
    checks = []
    for declared in profile["checks"]:
        row = ledger.get(declared["id"])
        checks.append({**declared, "status": VERDICTS.get(row["status"], "INCONCLUSIVE") if row else "INCONCLUSIVE",
                       "detail": row or "the evaluator ended before this check; see driver.log"})
    gates = {row["status"] for row in checks if row["gate"]}
    status = "FAIL" if "FAIL" in gates else "INCONCLUSIVE" if "INCONCLUSIVE" in gates else "PASS"
    return {"task": profile["task"], "profile": profile["profile"], "seeds": profile["seeds"], "checks": checks,
            **result_fields(checks, POLICY),
            "status": status, "complete": "INCONCLUSIVE" not in gates, "score_valid": status != "INCONCLUSIVE",
            "success": {"PASS": True, "FAIL": False}.get(status),
            "evidence": [name for name in EVIDENCE if (out / name).is_file() and (out / name).stat().st_size]}


def main():
    out = Path(sys.argv[1])
    result = build(json.loads(Path(__file__).with_name("profile.json").read_text()), out)
    (out / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    return EXIT[result["status"]]


if __name__ == "__main__":
    raise SystemExit(main())
