"""Translate a fresh S2 native evaluation into one result for every declared check."""
import hashlib
import json
from pathlib import Path
import sys

from grading.driver.rejections import PHASE, rejected_streams
from grading.evidence import PLANS
from grading.performance import collect

profile_file, output, mode = sys.argv[1:]
profile = json.loads(Path(profile_file).read_text())
out = Path(output)
seeds = profile["seeds"]
evidence = ["execution.log"]
# Remarks on the run. What makes a check doubtful goes into the status of that check.
issues = []
observations = []
receipts = []
MALFORMED = (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError, RecursionError)


def digest_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(8 * 1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def keep(*names):
    evidence.extend(name for name in names if name not in evidence and (out / name).is_file())


def confirmed_rejection(folder, seed, plan, facts):
    """The receipt and its files when all streams of the sole-v2 subtrial were refused as an unknown model."""
    receipt = rejected_streams(out / folder, seed, facts)
    if not receipt:
        return None
    receipt.update(seed=seed, plan=plan, source_sha256=facts["source_sha256"])
    proof = [f"{folder}/{name}" for name in (
        "rejected-streams.json", "incident-facts.json", "incident-wire.jsonl",
        f"subtrials/{PHASE}/prefix-unavailable.json")]
    # The capture record count covers both journals. Seal even an empty settlement journal for replay.
    settlement = f"{folder}/settlement-wire.jsonl"
    if (out / settlement).stat().st_size:
        proof.append(settlement)
    (out / proof[0]).write_text(json.dumps(receipt, indent=2) + "\n")
    keep(*proof, settlement)
    return {
        "check": "S2-RES-001", "evidence": proof,
        "reason": f"{seed}/{plan} {PHASE}: 20/20 authenticated sim-7b-v2 streams "
                  "returned HTTP 404 not_found before fault injection (10 per SDK)",
    }


try:
    native = json.loads((out / "native/result.json").read_text())
    reported = {row["id"]: row for row in native["checks"]}
    evidence.append("native/result.json")
except MALFORMED:
    native, reported = {}, {}
    issues.append("Native evaluator result missing or invalid")

# Trials whose capture is not the one of this submission. The native grader judged it.
unconfirmed = {}
for seed in seeds:
    for plan in PLANS:
        trial = f"trials/{seed}-{plan}"
        folder = f"{trial}/evidence"
        raw, sha_file, facts_file = f"{folder}/topology-raw.json", f"{trial}/topology-raw.sha256", f"{folder}/incident-facts.json"
        keep(f"{trial}/exit", f"{trial}/acquire.log", facts_file, f"{folder}/subtrials/phase-summary.json",
             f"{folder}/subtrials/{PHASE}/failure.txt")
        try:
            trial_exit = (out / trial / "exit").read_text().strip()
            if trial_exit != "0":
                issues.append(f"Acquisition of {seed}/{plan} ended with exit {trial_exit}")
        except OSError:
            issues.append(f"No acquisition of {seed}/{plan}")
        try:
            facts = json.loads((out / facts_file).read_text())
            issues.extend(f"{part} not observed: {reason}" for part, reason in facts["gaps"].items())
            receipts.append(confirmed_rejection(folder, seed, plan, facts))
        except MALFORMED:
            facts = {}
        try:
            checksum = (out / sha_file).read_text().split()[0]
            if digest_file(out / raw) != checksum:
                raise ValueError("the capture changed after its acquisition")
            if facts:
                if (facts["seed"], facts["plan"]) != (seed, plan) or native and facts["source_sha256"] != native["source_sha256"]:
                    raise ValueError("the capture belongs to another submission or trial")
                keep(raw, sha_file)
                observations.append({
                    "id": f"{plan}-{seed}", "seed": seed,
                    "topology_raw_sha256": checksum, "wire_records": facts["wire_capture"]["records"],
                    "fault_samples": facts["fault_samples"], "native_evidence": raw,
                    "wire_complete": facts["wire_capture"].get("errors") == []
                                     and facts["wire_capture"].get("dropped") == 0,
                })
        except MALFORMED as error:
            unconfirmed[seed, plan] = f"No confirmed capture for {seed}/{plan}: {type(error).__name__}: {error}"
            issues.append(unconfirmed[seed, plan])
index = "acquired-cases.json"
(out / index).write_text(json.dumps({"cases": observations}, indent=2) + "\n")
evidence.append(index)


def verdict(declared):
    """The status and detail of one check, by its own rows only."""
    row = reported.get(declared["id"])
    if not isinstance(row, dict) or row.get("status") not in ("PASS", "FAIL", "BLOCKED", "INCONCLUSIVE") or not row.get("detail"):
        return "INCONCLUSIVE", "No result of the native evaluator for this check"
    status, detail = row["status"], row["detail"]
    if status == "BLOCKED":
        return "INCONCLUSIVE", f"Native predicate blocked: {detail}"
    if status != "PASS" or not declared["gate"] or declared["id"] == "S2-BLD-001":
        return status, detail
    sdk = declared["id"].startswith("S2-SDK-")
    expected = [(seed, plan) for seed in seeds for plan in ((None,) if sdk else PLANS)]
    try:
        complete = (sorted((entry["seed"], str(entry.get("plan"))) for entry in detail)
                    == sorted((seed, str(plan)) for seed, plan in expected)
                    and all(entry["status"] == "PASS" for entry in detail))
    except MALFORMED:
        complete = False
    if not complete:
        return "INCONCLUSIVE", f"PASS without a passing row for every plan and seed: {detail}"
    doubts = [] if sdk else [unconfirmed[case] for case in expected if case in unconfirmed]
    return ("INCONCLUSIVE", "; ".join(doubts)) if doubts else (status, detail)


checks = []
for declared in profile["checks"]:
    status, detail = verdict(declared)
    checks.append({**declared, "status": status, "detail": detail})
rows = {row["id"]: row for row in checks}

build = rows["S2-BLD-001"]
try:
    problems = json.loads((out / "status-yaml.json").read_text())
    evidence.append("status-yaml.json")
    if problems:
        build.update(status="FAIL", detail={"build": build["detail"], "STATUS.yaml": problems})
except (OSError, ValueError):
    if build["status"] == "PASS":
        build.update(status="INCONCLUSIVE", detail="STATUS.yaml was not examined")

keep("native.log", "native/build.log", "capture-build.log", "signed.sha256", "container-launches.tsv")
for name in ("remaining-containers", "remaining-networks"):
    receipt = out / name
    if not receipt.is_file() or receipt.read_text().strip():
        issues.append(f"Unverified teardown: {name}")
verified = next((receipt for receipt in receipts if receipt), None) if mode == "submission" else None
if verified:
    rows[verified["check"]].update(status="FAIL", detail=verified["reason"])

gates = [row["status"] for row in checks if row["gate"]]
if verified and not native:
    # Nothing else has a verdict. The supervisor confirms this one failure from its evidence.
    status = "INCONCLUSIVE"
elif "FAIL" in gates:
    status = "FAIL"
else:
    status = "PASS" if all(gate == "PASS" for gate in gates) else "INCONCLUSIVE"
valid = status != "INCONCLUSIVE"
declarations = json.loads((Path(__file__).parent / "performance.json").read_text())
# Only a complete, independently confirmed reference may waive a comparison.
confirmed = (mode == "reference" and status == "PASS" and not issues
             and len(observations) == len(seeds) * len(PLANS)
             and all(type(row["wire_records"]) is int and row["wire_records"] > 0
                     and row["fault_samples"] and row["wire_complete"] for row in observations))
exemptions = {}
metrics = collect(checks, declarations, seeds, PLANS, exemptions=exemptions if confirmed else None)
result = {**profile, "checks": checks, "performance_metrics": metrics, "status": status,
          "complete": valid and "INCONCLUSIVE" not in gates, "score_valid": valid,
          "success": {"PASS": True, "FAIL": False, "INCONCLUSIVE": None}[status],
          "evidence": evidence, "infrastructure": issues, "acquisition_scope": "full"}
if exemptions:
    result["performance_exemptions"] = exemptions
if verified and not native:
    result["verified_failure"] = verified
(out / "result.json").write_text(json.dumps(result, indent=2) + "\n")
sys.exit({"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[status])
