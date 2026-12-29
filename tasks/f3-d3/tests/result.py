"""Write result.json: one row for every declared check, taken from the native grader's result."""
import json
from pathlib import Path
import re
import sys

profile_file, output, raw, native_exit = sys.argv[1:]
profile = json.loads(Path(profile_file).read_text())
output = Path(output)
evidence = output / "f3-d3-evidence"


def native_result():
    try:
        native = json.loads((evidence / "native-result.json").read_text())
        return {row["id"]: row for row in native["checks"]}, native["infrastructure"]
    except (OSError, ValueError, KeyError, TypeError) as error:
        return {}, [f"no native result: {type(error).__name__}: {error}"]


def observed_cases():
    """The cases that the driver reported, also when it did not live to write its capture."""
    log = evidence / "cases.jsonl"
    return len(set(re.findall(r'^\{"case": "([^"]+)"', log.read_text(errors="replace"), re.M))) if log.is_file() else 0


native, errors = native_result()
unobserved = {"status": "INCONCLUSIVE",
              "detail": f"The native grader ended with exit code {native_exit} and did not report this check; see run.log."}
checks = [{**check, **native.get(check["id"], unobserved)} for check in profile["checks"]]
gates = {row["status"] for row in checks if row["gate"]}
status = "FAIL" if "FAIL" in gates else "INCONCLUSIVE" if "INCONCLUSIVE" in gates else "PASS"
for kind in ("containers", "networks"):
    left = evidence / f"{kind}-remaining.txt"
    if not left.is_file() or left.stat().st_size:
        errors.append(f"the removal of this run's {kind} was not confirmed")
result = {
    **profile,
    "status": status,
    "complete": all(row["status"] != "INCONCLUSIVE" for row in checks),
    "score_valid": status != "INCONCLUSIVE",
    "success": {"PASS": True, "FAIL": False, "INCONCLUSIVE": None}[status],
    "checks": checks,
    "evidence": [str(path.relative_to(output)) for path in sorted(evidence.iterdir())
                 if path.is_file() and path.stat().st_size > 0],
    "observed_cases": observed_cases(),
    "raw_directory": raw,
    "native_exit": int(native_exit),
}
if errors:
    result["errors"] = errors
(output / "result.json").write_text(json.dumps(result, indent=2) + "\n")
print(f"{profile['task']} {status} ({result['observed_cases']} cases)")
sys.exit({"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[status])
