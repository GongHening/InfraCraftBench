"""Same-host comparison paired-v2 of a submission with the reference, used by the supervisor and summarize.

The inputs are trusted adapter observations. A bad observation from a submission
loses its test. A missing reference or a mismatched paired workload cannot score
the submission and must be retried by the supervisor.
"""
from fractions import Fraction
import math
import re


PERCENT = 95
# This manifest defines both admission and where the comparison earns points.
# Profiles own gate identities. Each task's performance.json owns its metrics.
STRATEGIES = {
    **dict.fromkeys(("F1-D2", "F1-D3", "F1-D4", "F1-D5", "F2-D2", "F2-D3", "F2-D4"), "inline"),
    **dict.fromkeys(("F3-D2", "F3-D3"), "none"),
    **dict.fromkeys(("S1", "S2", "S3", "S5", "S8", "S9", "S11", "S12",
                     "S13", "S14", "S18", "S19", "S20", "X2", "X3", "X5"), "separate"),
}
W_METRICS = ("w_put_ops_s", "w_put_p99_ms")


class ReferenceError(ValueError):
    """No valid paired baseline. Never convert this to a performance failure."""


def strategy(task):
    if task not in STRATEGIES:
        raise ValueError(f"unknown performance strategy for {task}")
    return STRATEGIES[task]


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
    if task == "F1-D5":
        for name, direction in zip(W_METRICS, ("higher", "lower")):
            if policy.get(name) != {"check": "F1-D5-SLO-001", "direction": direction}:
                raise ValueError(f"missing or invalid W policy for {name}")
    if mode == "separate" and set(gates.values()) != {"PASS"}:
        return []
    return sorted(owner for owner in owners if gates[owner] == "PASS")


def _number(x):
    return (type(x) is int or type(x) is float and math.isfinite(x)) and x >= 0


def _measured(task, name, value):
    if not _number(value):
        return False
    # These tests require successful work. A failure to recover in a short
    # S2 observation window, in contrast, can legitimately have zero RPS.
    positive = (
        task in ("F1-D3", "F1-D4", "F1-D5") and name == "w_put_ops_s"
        or task == "S1" and name.endswith("_goodput_per_s")
        or task == "S2" and name in ("baseline_rps", "interactive_rps", "batch_rps")
        or task == "S5" and name.endswith("_migration_bytes_per_s")
        or task == "S18" and name == "clean_tokens_per_second"
    )
    return value > 0 or not positive


def _scalar(rule, candidate, reference):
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


def _windows(data, metrics):
    windows = data.get("performance_windows")
    if not isinstance(windows, list) or len(windows) != 3:
        return None
    for row in windows:
        if (not isinstance(row, dict) or set(row) != {*W_METRICS, "errors"}
                or type(row["errors"]) is not int or row["errors"] < 0
                or not all(_number(row[name]) for name in W_METRICS)
                or row["errors"] == 0 and row["w_put_ops_s"] == 0):
            return None
    # The separately reported medians are bound to the three raw windows,
    # but never compared as the basis for awarding credit.
    for name in W_METRICS:
        if not _number(metrics.get(name)) or sorted(w[name] for w in windows)[1] != metrics[name]:
            return None
    return windows


def _joint_windows(report, policy, candidate, reference, measured, baseline):
    ref = _windows(reference, baseline)
    if ref is None or sum(row["errors"] == 0 for row in ref) < 2:
        raise ReferenceError("F1-D5 requires three W windows and at least two error-free reference windows")
    sub = _windows(candidate, measured)
    rows = report["windows"] = []
    if sub is not None:
        for i, (c, r) in enumerate(zip(sub, ref), 1):
            metrics = {name: _scalar(policy[name], c[name], r[name]) for name in W_METRICS}
            passed = c["errors"] == r["errors"] == 0 and all(m["status"] == "PASS" for m in metrics.values())
            rows.append(dict(window=i, submission_errors=c["errors"], reference_errors=r["errors"],
                             metrics=metrics, status="PASS" if passed else "FAIL"))
    passed = sum(row["status"] == "PASS" for row in rows) >= 2
    for name in W_METRICS:
        row = dict(policy[name], aggregation="joint_2_of_3", reference=baseline[name],
                   status="PASS" if passed else "FAIL", attainment=None)
        if sub is None:
            row["reason"] = "missing or invalid submission W windows"
        else:
            row["submission"] = measured[name]
        report["metrics"][name] = row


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
    if task == "F1-D5":
        _joint_windows(report, policy, candidate, reference, measured, baseline)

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
            row = _scalar(rule, measured[name], baseline[name])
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
