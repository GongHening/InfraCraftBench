"""Check one submission result against its receipt, and recompute its verdict and score.

The rules come from this checkout and the observations from the retained evidence.
Never import code from a run.
"""
from fractions import Fraction
from hashlib import sha256
import json
import math
from pathlib import Path
import re
import runpy

from ..paths import checkout_root
from . import comparison, qualification
from .checks import score_submission
from .rubric import PERFORMANCE_POINTS, RUBRIC_VERSION, rubric_for, unique_keys
from .verified_failure import validate_failure

TASKS_DIR = checkout_root() / "tasks"
RECEIPT = ".bench/receipt.json"


def checked_profile(task, result, receipt):
    directory = TASKS_DIR / task.lower() / "tests"
    raw = (directory / "profile.json").read_bytes()
    matrix = directory / "grading/matrix_config.py"
    if matrix.is_file():
        profile, mode = runpy.run_path(str(matrix))["profile_for_replay"](raw, result["profile"])
    else:
        profile, mode = json.loads(raw), None
    if (profile["task"] != task or result["profile"] != profile["profile"]
            or result["seeds"] != profile["seeds"] or any(type(s) is not int for s in result["seeds"])
            or result["profile_sha256"] != receipt["profile_sha256"]):
        raise ValueError("unexpected profile, seeds or profile digest")
    # A receipt describes its own run. Check semantics against the checkout, not file bytes.
    policy = result["performance_policy_sha256"]
    rules = {}
    if comparison.strategy(task) != "none":
        raw_policy = (directory / "performance.json").read_bytes()
        rules = json.loads(raw_policy, object_pairs_hook=unique_keys)
        if not isinstance(rules, dict) or not rules:
            raise ValueError("empty performance policy")
    if policy != receipt["performance_policy_sha256"] or bool(rules) != bool(policy):
        raise ValueError("performance policy digest mismatch")
    return profile, mode, rules


def checked_rubric(task, result, receipt, profile, policy):
    if (any(data["rubric_version"] != RUBRIC_VERSION for data in (result, receipt))
            or result["rubric_sha256"] != receipt["rubric_sha256"]):
        raise ValueError("inconsistent rubric or unsupported scoring format")
    return rubric_for(profile, policy, (TASKS_DIR / task.lower() / "tests/rubric.json").read_bytes())


def functional_statuses(checks, profile):
    expected = {row["id"]: row["gate"] for row in profile["checks"]}
    statuses = {}
    for row in checks:
        gate = expected.pop(row["id"], None)
        if gate is None or row["gate"] is not gate or row["status"] not in ("PASS", "FAIL"):
            raise ValueError("invalid, duplicate or unknown check")
        if "observation_status" in row and (row["observation_status"], row["status"]) != ("INCONCLUSIVE", "FAIL"):
            raise ValueError("invalid verdict for an unobserved check")
        if gate:
            statuses[row["id"]] = row["status"]
    if expected:
        raise ValueError("incomplete checks")
    return statuses


def number(value):
    return type(value) is int or (type(value) is float and math.isfinite(value))


def _same(a, b):
    """Preserve the distinction between true, 1 and 1.0 in replayed JSON."""
    return json.dumps(a, sort_keys=True) == json.dumps(b, sort_keys=True)


def _read_bound(root, name, digest):
    """Only fixed paths below the run, with no symlink in any component."""
    path = root / name
    if path.resolve() != path or not path.is_file():
        raise ValueError(f"missing or unsafe paired evidence: {name}")
    raw = path.read_bytes()
    if sha256(raw).hexdigest() != digest:
        raise ValueError(f"paired evidence digest mismatch: {name}")
    return json.loads(raw, object_pairs_hook=unique_keys)


def _native(root, result, receipt, profile):
    native = _read_bound(root, ".bench/native-result.json", receipt["native_result_sha256"])
    return _observations(native, result, receipt, profile)


def _observations(native, result, receipt, profile):
    if (not isinstance(native, dict) or any(not _same(native[k], profile[k]) for k in ("task", "profile", "seeds"))
            or result["source_inputs_sha256"] != receipt["source_inputs_sha256"]
            or not re.fullmatch("[0-9a-f]{64}", result["source_inputs_sha256"])):
        raise ValueError("paired native result has inconsistent inputs")
    for key in ("performance_metrics", "performance_workloads", "performance_windows", "performance_exemptions"):
        if (key in result) != (key in native) or not _same(result.get(key), native.get(key)):
            raise ValueError(f"normalized {key} differs from the adapter result")
    # The only permitted changes to hard statuses are unobserved cases
    # and the translation of INCONCLUSIVE to FAIL on a graded submission.
    gates = {row["id"]: row["gate"] for row in profile["checks"]}
    missing = set(profile["coverage"].get("case_ids", [])) - set(receipt["coverage"]["cases"])
    uncovered = {re.split("[/#:]", str(key), maxsplit=1)[0] for key in missing}
    states = {}
    for row in native["checks"]:
        key = row["id"]
        if (key not in gates or row["gate"] is not gates.pop(key)
                or row["status"] not in ("PASS", "FAIL", "INCONCLUSIVE")):
            raise ValueError("invalid paired native observations")
        if row["gate"]:
            states[key] = "PASS" if row["status"] == "PASS" and key not in uncovered else "FAIL"
    actual = {row["id"]: row["status"] for row in result["checks"] if row["gate"]}
    if gates or states != actual:
        raise ValueError("hard checks differ from the adapter result")
    return native


def _attempts(root, report, task):
    attempts = report["attempts"]
    if not isinstance(attempts, list) or len(attempts) not in (1, 2):
        raise ValueError("missing or invalid reference attempts")
    for i, row in enumerate(attempts, 1):
        last = i == len(attempts)
        if (type(row["attempt"]) is not int or row["attempt"] != i
                or row["status"] != ("PASS" if last else "FAIL")):
            raise ValueError("invalid reference attempt order")
        if last:
            if "reason" in row:
                raise ValueError("successful reference attempt must not report a failure")
            for key in ("reference_result", "reference_run_id", "reference_result_sha256"):
                if report[key] != row[key]:
                    raise ValueError("reference attempt differs from the selected run")
        elif not isinstance(row.get("reason"), str) or not row["reason"].strip():
            raise ValueError("reference retry without a reason")
        name = ".bench/reference/result.json" if last else ".bench/reference-first/result.json"
        if not last and not row.get("reference_result"):
            # An early failure may have no result or run ID.
            if row.get("reference_result_sha256") or (root / name).exists():
                raise ValueError("missing reference attempt identity")
            continue
        if row["reference_result"] != name:
            raise ValueError("invalid reference result path")
        data = _read_bound(root, name, row["reference_result_sha256"])
        if (data["run_id"] != row["reference_run_id"] or data["task"] != task
                or not re.fullmatch(rf"single-host-{task.lower()}-[a-f0-9]{{32}}", data["run_id"])):
            raise ValueError("inconsistent reference attempt identity")
        if last:
            return data


def _reference_pass(receipt, profile, ref, other, native, mode):
    if (ref["receipt"] != RECEIPT or ref["run_id"] != other["run_id"] or ref["run_id"] == receipt["run_id"]
            or other["source"] != "bundled-reference" or other["errors"] or other["strict_status"] != "PASS"
            or ref["status"] != "PASS" or not all(ref[k] is True for k in
                                                  ("coverage_attested", "complete", "score_valid", "success"))
            or other["coverage"]["attested"] is not True or other["coverage"]["issues"]
            or any(data["score"] is not None or data["partial_score"] is not None or data["tests"] != []
                   or data["performance_score_status"] != "REFERENCE_ONLY" for data in (ref, other))
            or other["performance"]["mode"] != mode
            or not _same(ref["performance"], other["performance"])
            or any(not _same(ref[k], profile[k]) for k in ("task", "profile", "seeds"))):
        raise ValueError("paired reference is not an attested correctness PASS")
    for key in ("profile_sha256", "performance_policy_sha256", "rubric_version", "rubric_sha256"):
        if receipt[key] != other[key] or ref[key] != other[key]:
            raise ValueError(f"paired reference differs in {key}")
    for key in ("host", "engine"):
        if not isinstance(receipt[key], dict) or not receipt[key] or not _same(receipt[key], other[key]):
            raise ValueError(f"paired reference differs in {key}")
    if not all(re.fullmatch("[0-9a-f]{64}", other["pair_environment"][k])
               for k in ("seed_sha256", "resources_sha256")):
        raise ValueError("invalid pair environment")
    _observations(native, ref, other, profile)
    if (native["status"] != "PASS" or native.get("success") != 1
            or native.get("complete") is not True or native.get("score_valid") is not True
            or not _same(native["checks"], ref["checks"])
            or any(c["gate"] and c["status"] != "PASS" for c in native["checks"])):
        raise ValueError("reference hard checks must pass")
    return native


def _ordered_times(*times):
    if (not all(isinstance(t, str) and re.fullmatch(r"[0-9]{1,16}\.[0-9]{9}", t) for t in times)
            or list(map(Fraction, times)) != sorted(map(Fraction, times))):
        raise ValueError("reference outside the submission run")


def _exact_coverage(profile, other):
    coverage = other["coverage"]
    if (not _same(sorted(profile["coverage"]["case_ids"]), sorted(coverage["cases"]))
            or not _same(profile["seeds"], coverage["seeds"])
            or set(profile["roles"]) != set(coverage["roles"])
            or coverage["observations_valid"] is not True):
        raise ValueError("incomplete reference coverage")


def qualified_profile(raw, receipt, profile, policy, *, previous=True):
    ref, other, native = qualification.unpack(raw)
    qualification.check_context(receipt, other)
    _reference_pass(receipt, profile, ref, other, native, "reference-correctness")
    _exact_coverage(profile, other)
    if not re.fullmatch(rf"single-host-{profile['task'].lower()}-[a-f0-9]{{32}}", ref["run_id"]):
        raise ValueError("invalid qualification identity")
    if previous:
        _ordered_times(other["started"], other["finished"], receipt["started"])
        if other["pair_environment"]["seed_sha256"] == receipt["pair_environment"]["seed_sha256"]:
            raise ValueError("qualification must be from a different pair")
    else:
        _ordered_times(receipt["started"], other["started"], other["finished"])
        if not _same(receipt["pair_environment"], other["pair_environment"]):
            raise ValueError("qualification does not match its pair")
    return qualification.measurement_profile(profile, policy)


def _reference(root, receipt, profile, report, policy):
    ref = _attempts(root, report, profile["task"])
    folder = root / ".bench/reference"
    other = _read_bound(folder, RECEIPT, ref["receipt_sha256"])
    if not _same(receipt["pair_environment"], other["pair_environment"]):
        raise ValueError("paired reference differs in pair_environment")
    _ordered_times(receipt["started"], other["started"], other["finished"], receipt["finished"])
    mode = other["performance"]["mode"]
    if mode == qualification.MODE:
        if len(report["attempts"]) != 1:
            raise ValueError("the retry must use a full reference")
        qualification.check_context(receipt, other)
        path = folder / qualification.PROOF
        if path.resolve() != path or not path.is_file():
            raise ValueError("missing or unsafe reference qualification")
        raw = path.read_bytes()
        if qualification.digest(raw) != other["performance"]["qualification_sha256"]:
            raise ValueError("reference qualification digest mismatch")
        profile = qualified_profile(raw, receipt, profile, policy)
        _exact_coverage(profile, other)
    elif mode != "reference-correctness":
        raise ValueError("unexpected reference mode")
    native = _read_bound(folder, ".bench/native-result.json", other["native_result_sha256"])
    return _reference_pass(receipt, profile, ref, other, native, mode)


def performance_statuses(directory, result, receipt, profile, policy):
    report = result.get("performance")
    if not _same(report, receipt.get("performance")):
        raise ValueError("performance report differs from receipt")
    if not policy:
        if report is not None:
            raise ValueError("unexpected performance report")
        return {}
    task, checks = profile["task"], result["checks"]
    candidate = reference = None
    if comparison.eligible(task, policy, checks):
        root = directory.resolve()
        candidate = _native(root, result, receipt, profile)
        reference = _reference(root, receipt, profile, report, policy)
    elif any(report.get(k) for k in ("attempts", "reference_result", "reference_result_sha256", "reference_run_id")):
        raise ValueError("reference supplied without eligible checks")
    replay = comparison.compare(task, policy, checks, candidate, reference)
    allowed = set(replay) | {"attempts", "reference_result", "reference_run_id", "reference_result_sha256"}
    if set(report) - allowed or any(not _same(report.get(k), v) for k, v in replay.items()):
        raise ValueError("performance metric verdict or evidence differs from replay")
    if replay["strategy"] == "separate" and not replay["eligible"]:
        return {rule["check"]: "FAIL" for rule in policy.values()}
    return replay["owners"]


def checked_tests(tests, weights):
    if not isinstance(tests, list):
        raise ValueError("tests must be an array")
    observations = {}
    for row in tests:
        test = row["id"]
        if (test not in weights or test in observations or row["status"] not in ("PASS", "FAIL")
                or not number(row["weight"]) or row["weight"] != float(weights[test])
                or set(row) != {"id", "status", "weight"}):
            raise ValueError(f"invalid, duplicate or misweighted test: {test}")
        observations[test] = row["status"]
    if observations.keys() != weights.keys():
        raise ValueError("incomplete tests")
    return observations


def verify_verdict(directory, result, receipt, profile, policy, groups):
    status = result["status"]
    errors = receipt["errors"]
    if receipt["strict_status"] != status:
        raise ValueError("strict verdict differs from receipt")
    for key in ("partial_score", "score"):
        if type(result[key]) is not type(receipt[key]) or result[key] != receipt[key]:
            raise ValueError(f"{key} differs from receipt")
    if "strict_only" in result or "strict_only" in receipt:
        raise ValueError("strict-only results use a previous scoring format")
    if (status not in ("PASS", "FAIL") or result["success"] is not (status == "PASS")
            or result["score_valid"] is not True or result["complete"] is not True
            or not isinstance(errors, list) or result.get("errors", []) != errors
            or result.get("warnings", []) != receipt["warnings"]):
        raise ValueError("inconsistent verdict or errors")

    functional = functional_statuses(result["checks"], profile)
    if errors and "PASS" in functional.values():
        raise ValueError("a run without a verified result cannot earn credit")
    # The coverage record is missing only when the run ended before it was made.
    coverage = receipt.get("coverage", {} if errors else None)
    if coverage:
        attested = coverage["attested"]
        if (type(attested) is not bool or not isinstance(coverage["issues"], list)
                or attested is not (not coverage["issues"])):
            raise ValueError("inconsistent coverage")
        # A case names its check before the first / # or :. Without its cases a check is not observed.
        missing = set(profile["coverage"].get("case_ids", [])) - set(coverage["cases"])
        if any(functional.get(re.split("[/#:]", str(case), maxsplit=1)[0]) == "PASS" for case in missing):
            raise ValueError("a passing check lacks coverage")
    if result["coverage_attested"] is not (coverage or {}).get("attested", False):
        raise ValueError("inconsistent coverage")
    weights = {check: Fraction(group.points, len(group.checks)) for group in groups for check in group.checks}
    performance = performance_statuses(directory, result, receipt, profile, policy)
    expected = dict(functional)
    if comparison.strategy(profile["task"]) == "inline":
        expected.update(performance)
    else:
        for owner, state in performance.items():
            test = f"perf:{owner}"
            weights[test] = Fraction(PERFORMANCE_POINTS, len(performance))
            expected[test] = state
    if checked_tests(result["tests"], weights) != expected or checked_tests(receipt["tests"], weights) != expected:
        raise ValueError("test verdict differs from functional or performance observations")
    passed = "FAIL" not in expected.values()
    earned = sum(weights[test] for test, state in expected.items() if state == "PASS")
    partial = Fraction(earned, sum(weights.values()))
    if (passed != (status == "PASS") or not number(result["partial_score"]) or not number(result["score"])
            or result["partial_score"] != float(partial) or result["score"] != float(100 * partial)):
        raise ValueError("score or verdict differs from weighted tests")

    fields = score_submission(groups, result["checks"], policy, result.get("performance"))
    # Group names can be translated. The IDs, checks and scores still have to match.
    def scored_groups(data):
        return [{k: v for k, v in row.items() if k != "name"} for row in data["group_scores"]]

    if (not _same(result["group_scores"], receipt["group_scores"])
            or not _same(scored_groups(result), scored_groups(fields))):
        raise ValueError("group_scores differ from the verified test outcomes")
    for key in ("base_points", "performance_points", "performance_score",
                "performance_score_status", "performance_by_check"):
        if any(not _same(data[key], fields[key]) for data in (result, receipt)):
            raise ValueError(f"{key} differs from the verified test outcomes")

    if "verified_failure" in result or "verified_failure" in receipt:
        if (status != "FAIL" or errors or receipt["driver_exit"] != 2
                or result["verified_failure"] != receipt["verified_failure"]):
            raise ValueError("inconsistent verified failure evidence")
        validate_failure(profile, result["checks"], result["verified_failure"], coverage,
                         receipt["raw_evidence_sha256"], result["evidence"], receipt["containers"])
    return expected


def check_proof_files(directory, receipt):
    """Recheck locally retained evidence. A compact export may omit the raw files."""
    root = directory.resolve()
    files = {name: receipt["raw_evidence_sha256"][name] for name in receipt["verified_failure"]["evidence"]}
    files[".bench/native-result.json"] = receipt["native_result_sha256"]
    for name, digest in files.items():
        path = root / name
        if path.resolve() != path or not re.fullmatch("[0-9a-f]{64}", digest):
            raise ValueError(f"invalid proof path or digest: {name}")
        if not path.exists():
            continue
        if not path.is_file():
            raise ValueError(f"expected regular proof file: {name}")
        actual = sha256()
        with path.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                actual.update(block)
        if actual.hexdigest() != digest:
            raise ValueError(f"proof digest mismatch: {name}")


def read_run(path):
    """Return the task, its verified outcomes, a summary row and the matrix mode of one run."""
    file = path / "result.json" if path.is_dir() else path
    if file.name != "result.json" or file.is_symlink() or not file.is_file():
        raise ValueError("expected a directory or its regular result.json")
    result = json.loads(file.read_bytes(), object_pairs_hook=unique_keys)
    task = result["task"]
    if task not in comparison.TASKS:
        raise ValueError(f"unknown task {task!r}")
    sidecar = file.parent / RECEIPT
    if (result["receipt"] != RECEIPT or sidecar.parent.is_symlink()
            or sidecar.is_symlink() or not sidecar.is_file()):
        raise ValueError(f"expected a regular {RECEIPT}")
    raw = sidecar.read_bytes()
    if result["receipt_sha256"] != sha256(raw).hexdigest():
        raise ValueError("receipt digest mismatch")
    receipt = json.loads(raw, object_pairs_hook=unique_keys)
    if receipt["source"] != "submission":
        raise ValueError("only submissions can be summarized")
    if (result["run_id"] != receipt["run_id"]
            or not re.fullmatch(rf"single-host-{task.lower()}-[a-f0-9]{{32}}", result["run_id"])):
        raise ValueError("run identity mismatch")
    profile, mode, policy = checked_profile(task, result, receipt)
    groups = checked_rubric(task, result, receipt, profile, policy)
    outcomes = verify_verdict(file.parent, result, receipt, profile, policy, groups)
    run = {k: result[k] for k in ("profile", "run_id", "status", "partial_score", "rubric_sha256")}
    if "verified_failure" in result:
        check_proof_files(file.parent, receipt)
        run["verified_failure"] = result["verified_failure"]
    return task, outcomes, run, mode
