"""Same-host comparison paired-v2 of a submission with the reference, used by the supervisor and summarize.

The inputs are trusted adapter observations. A bad observation from a submission
loses its test. A missing reference or a mismatched paired workload cannot score
the submission and must be retried by the supervisor.
"""
from fnmatch import fnmatchcase
from fractions import Fraction
from functools import cache
import math
import re
import runpy

from ..paths import available_tasks, checkout_root, read_toml


PERCENT = 95
TASKS = available_tasks()


class ReferenceError(ValueError):
    """No valid paired baseline. Never convert this to a performance failure."""


@cache
def _verifier(task):
    if task not in TASKS:
        raise ValueError(f"unknown performance strategy for {task}")
    return read_toml(checkout_root() / "tasks" / task.lower() / "task.toml")["verifier"]


def strategy(task):
    mode = _verifier(task)["performance"]
    if mode not in ("inline", "separate", "none"):
        raise ValueError(f"unknown performance strategy for {task}")
    return mode


@cache
def _comparison(task):
    """Load optional rules only from the selected task in the trusted checkout."""
    if _verifier(task).get("custom_comparison"):
        path = checkout_root() / "tasks" / task.lower() / "tests/comparison.py"
        return runpy.run_path(str(path))
    return None


def eligible(task, policy, checks):
    """The input checks already account for coverage, gaps and unusable evidence."""
    mode = strategy(task)
    if not isinstance(policy, dict) or bool(policy) != (mode != "none"):
        raise ValueError(f"{task} performance policy disagrees with its strategy")
    gates = {row["id"]: row["status"] for row in checks if row["gate"]}
    owners = set()
    for name, rule in policy.items():
        if (not isinstance(name, str) or not re.fullmatch("[a-z][a-z0-9_]*", name)
                or not isinstance(rule, dict) or set(rule) - {"check", "direction", "optional"}
                or rule.get("check") not in gates or rule.get("direction") not in ("lower", "higher")
                or type(rule.get("optional", False)) is not bool
                or mode == "inline" and rule.get("optional")):
            raise ValueError(f"invalid performance policy for {task} {name}")
        owners.add(rule["check"])
    custom = _comparison(task)
    if custom is not None:
        custom["validate_policy"](policy)
    if mode == "separate" and set(gates.values()) != {"PASS"}:
        return []
    return sorted(owner for owner in owners if gates[owner] == "PASS")


def valid_number(x):
    return (type(x) is int or type(x) is float and math.isfinite(x)) and x >= 0


def _measured(task, name, value):
    if not valid_number(value):
        return False
    patterns = _verifier(task).get("positive_metrics", ())
    return value > 0 or not any(fnmatchcase(name, pattern) for pattern in patterns)


def compare_scalar(rule, candidate, reference):
    # Use decimal strings and cross-products. The inclusive boundary also
    # handles a zero target, including a legitimate all-zero observation.
    c, r = Fraction(str(candidate)), Fraction(str(reference))
    observed, target = (c, r) if rule["direction"] == "higher" else (r, c)
    observed *= 100
    target *= PERCENT
    passed = observed >= target
    attainment = 1.0 if passed else min(float(observed / target), math.nextafter(1.0, 0.0))
    return dict(rule, submission=candidate, reference=reference, attainment=attainment,
                status="PASS" if passed else "FAIL")


def _workloads(owners, candidate, reference):
    left, right = candidate.get("performance_workloads"), reference.get("performance_workloads")
    workloads = {}
    for owner in owners:
        c = left.get(owner) if isinstance(left, dict) else None
        r = right.get(owner) if isinstance(right, dict) else None
        if not isinstance(r, str) or not re.fullmatch("[0-9a-f]{64}", r):
            raise ReferenceError(f"missing or invalid reference workload for {owner}")
        if not isinstance(c, str) or not re.fullmatch("[0-9a-f]{64}", c):
            c = None
        elif c != r:
            raise ReferenceError(f"paired workloads differ for {owner}")
        workloads[owner] = dict(submission=c, reference=r)
    return workloads


def compare(task, policy, checks, candidate, reference):
    """Compare qualified owners exactly once. No eligible owner needs no reference."""
    mode = strategy(task)
    ready = eligible(task, policy, checks)
    report = dict(mode="paired", strategy=mode, minimum_percent=PERCENT, status="NOT_RUN",
                  eligible=ready, metrics={}, owners={})
    if not ready:
        return report
    candidate = candidate if isinstance(candidate, dict) else {}
    measured = candidate.get("performance_metrics")
    measured = measured if isinstance(measured, dict) else {}
    if not isinstance(reference, dict) or not isinstance(reference.get("performance_metrics"), dict):
        raise ReferenceError("missing reference measurements")
    baseline = reference["performance_metrics"]
    exemptions = reference.get("performance_exemptions", {})
    if not isinstance(exemptions, dict) or any(
            not policy.get(k, {}).get("optional") or k in baseline or not isinstance(v, str) or not v.strip()
            for k, v in exemptions.items()):
        raise ReferenceError("invalid reference performance exemption")
    workloads = {}
    if mode == "inline":
        workloads = report["workloads"] = _workloads(ready, candidate, reference)
    custom = _comparison(task)
    if custom is not None:
        custom["compare_metrics"](report, policy, candidate, reference, measured, baseline)

    for name, rule in policy.items():
        owner = rule["check"]
        if owner not in ready or name in report["metrics"]:
            continue
        if name in exemptions:
            row = dict(rule, status="NOT_APPLICABLE", attainment=None, reason=exemptions[name])
        elif not _measured(task, name, baseline.get(name)):
            raise ReferenceError(f"missing or invalid reference measurement for {name}")
        elif not _measured(task, name, measured.get(name)):
            row = dict(rule, reference=baseline[name], status="FAIL", attainment=0.0,
                       reason="missing or invalid submission measurement")
        else:
            row = compare_scalar(rule, measured[name], baseline[name])
        report["metrics"][name] = row

    owners = report["owners"]
    for row in report["metrics"].values():
        if row["status"] == "NOT_APPLICABLE":
            continue
        owner = row["check"]
        if mode == "inline" and workloads[owner]["submission"] is None:
            row.update(status="FAIL", attainment=0.0, reason="missing or invalid submission workload")
        if row["status"] == "FAIL" or owner not in owners:
            owners[owner] = row["status"]
    if not owners:
        raise ReferenceError("no applicable performance checks")
    report["status"] = "FAIL" if "FAIL" in owners.values() else "PASS"
    return report
