"""Same-host comparisons for metrics owned by mandatory correctness checks."""
from __future__ import annotations

from fractions import Fraction
import json
import math
import re

# Compare speeds, not durations. Integer cross products include exact boundary values.
PERCENT = 95


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate performance policy key: {key}")
        result[key] = value
    return result


def policy_for(directory, profile):
    path = directory / "performance.json"
    if not path.exists():
        return {}
    gates = {row["id"] for row in profile["checks"] if row["gate"]}
    policy = json.loads(path.read_text(), object_pairs_hook=_unique)
    if not isinstance(policy, dict) or not policy:
        raise ValueError("performance policy must be a nonempty object")
    for name, rule in policy.items():
        if (not re.fullmatch(r"[a-z][a-z0-9_]*", name) or not isinstance(rule, dict)
                or set(rule) - {"check", "direction", "optional"}
                or not isinstance(rule.get("check"), str) or rule["check"] not in gates
                or rule.get("direction") not in ("lower", "higher")
                or type(rule.get("optional", False)) is not bool):
            raise ValueError(f"invalid performance policy for {name}")
    return policy


def _valid(value):
    return type(value) is int and value >= 0 or type(value) is float and math.isfinite(value) and value >= 0


def _attainment(row) -> Fraction:
    """Fraction of the 95% performance target met, capped at one."""
    c = Fraction(str(row["submission"]))
    r = Fraction(str(row["reference"]))
    observed, target = (r, c) if row["direction"] == "lower" else (c, r)
    # The inclusive cross-product test also handles a zero target, including 0/0.
    observed *= 100
    target *= PERCENT
    return Fraction(1) if observed >= target else observed / target


def compare(policy, candidate, reference):
    """Compare every metric. A measurement that is missing where it is needed fails the metric.

    An optional metric belongs to an event that need not occur. It applies when the reference has it.
    Without any reference run (None) nothing can be shown to meet its target, so every metric fails.
    """
    candidate = candidate if isinstance(candidate, dict) else {}
    comparisons = {}
    for name, rule in policy.items():
        row = comparisons[name] = dict(rule)
        if rule.get("optional") and reference is not None and name not in reference:
            row.update(status="NOT_APPLICABLE", attainment=None)
            continue
        absent = [source for source, metrics in (("submission", candidate), ("reference", reference or {}))
                  if not _valid(metrics.get(name))]
        if absent:
            row.update(status="FAIL", attainment=0.0, reason="no valid measurement of the " + " and the ".join(absent))
            continue
        row.update(submission=candidate[name], reference=reference[name])
        score = _attainment(row)
        row["status"] = "PASS" if score == 1 else "FAIL"
        # A miss by one unit in a very large measurement can round up to 1.0.
        row["attainment"] = 1.0 if score == 1 else min(float(score), math.nextafter(1.0, 0.0))
    return comparisons


def owner_scores(comparisons) -> dict[str, Fraction]:
    """Count each applicable check once, using its weakest metric."""
    scores = {}
    for row in comparisons.values():
        if row["status"] == "NOT_APPLICABLE":
            continue
        owner = row["check"]
        # Rebuild the exact ratio from measurements, never from the display float.
        score = _attainment(row) if "submission" in row else Fraction(0)
        scores[owner] = min(scores.get(owner, score), score)
    if not scores:
        raise ValueError("no applicable performance metrics")
    return scores


def apply_comparison(result, comparisons):
    """Update a normalized verdict only after the entire functional suite passed."""
    failed = {}
    for metric, row in comparisons.items():
        if row["status"] == "FAIL":
            failed.setdefault(row["check"], []).append(metric)
    if not failed:
        return
    result["checks"] = [
        {**row, "status": "FAIL", "failed_metrics": failed[row["id"]]}
        if row["id"] in failed else row for row in result["checks"]
    ]
    result.update(status="FAIL", success=False)
