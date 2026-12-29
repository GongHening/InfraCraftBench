"""Reduce measurements from complete evaluator rows, separately from verdicts."""
import math
from statistics import median


def number(value):
    return type(value) in (int, float) and value >= 0 and math.isfinite(value)


def observation(row, name, worst):
    detail = row.get("metrics", row.get("detail"))
    if isinstance(detail, dict):
        return detail.get(name)
    if isinstance(detail, list) and detail and all(isinstance(d, dict) and number(d.get(name)) for d in detail):
        return worst(d[name] for d in detail)
    return None


def no_rejections(row):
    """A complete, fully admitted burst is affirmative evidence of inapplicability."""
    detail = row.get("detail")
    return (isinstance(detail, dict)
            and type(detail.get("accepted")) is int and detail["accepted"] == 4320
            and type(detail.get("rejected")) is int and detail["rejected"] == 0
            and "rejected_p99_ms" in detail and detail["rejected_p99_ms"] is None)


def collect(checks, declarations, seeds, plans, *, exemptions=None):
    """Use every seed. Recovery and goodput compare each plan's middle seed."""
    checks = {check["id"]: check for check in checks if check.get("gate") is True}
    output = {}
    for name, spec in declarations.items():
        identifier = spec["check"]
        check = checks.get(identifier)
        if not check or not isinstance(check.get("detail"), list):
            continue
        rows = check["detail"]
        groups = (None,) if identifier.startswith("S2-SDK-") else plans
        expected = {(group, seed) for group in groups for seed in seeds}
        if len(rows) != len(expected) or not all(isinstance(row, dict) for row in rows):
            continue
        index = {(row.get("plan"), row.get("seed")): row for row in rows}
        if set(index) != expected or any(row.get("status") != "PASS" for row in rows):
            continue
        worst = max if spec["direction"] == "lower" else min
        reduce_plan = median if identifier in {"S2-REC-001", "S2-GP-001"} else worst
        values = {k: observation(row, name, worst) for k, row in index.items()}
        # Reject latency does not exist in a trial without rejections.
        if spec.get("optional"):
            if any(v is None and (not isinstance(index[k].get("detail"), dict)
                                  or index[k]["detail"].get("rejected") != 0)
                   for k, v in values.items()):
                continue
            values = {k: v for k, v in values.items() if v is not None}
            if (exemptions is not None and not values and index and name == "rejected_p99_ms"
                    and check.get("status") == "PASS" and all(no_rejections(row) for row in index.values())):
                exemptions[name] = "All 4320 calls admitted in every measured burst, no rejection latency exists."
        if not values or not all(number(v) for v in values.values()):
            continue
        by_plan = [[values[p, seed] for seed in seeds if (p, seed) in values] for p in groups]
        output[name] = worst(reduce_plan(group) for group in by_plan if group)
    return output
