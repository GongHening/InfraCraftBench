"""Scoring rule binary-v3: every test of a submission is PASS or FAIL, and only PASS earns its weight.

Only this boundary translates the adapter's internal three-state protocol. The
supervisor passes one row per declared check, also when a run left no usable result.
"""
from fractions import Fraction

from .rubric import PERFORMANCE_POINTS


def binary_checks(checks):
    """Keep the observations for diagnostics, never grant credit for a gap."""
    result = []
    for row in checks:
        state = row["status"]
        if state not in ("PASS", "FAIL", "INCONCLUSIVE"):
            raise ValueError("unknown native status")
        if state == "INCONCLUSIVE":
            row = dict(row, status="FAIL", observation_status=state)
        result.append(row)
    return result


def _performance_verdicts(states, policy, report):
    """Validate comparisons against hard observations before combining verdicts."""
    if not policy:
        if report is not None:
            raise ValueError("unexpected performance report")
        return {}
    owners = {rule["check"] for rule in policy.values()}
    if not owners <= states.keys() or not report or report.get("strategy") not in ("inline", "separate"):
        raise ValueError("missing performance gates or strategy")
    separate = report["strategy"] == "separate"
    ready = {key for key in owners if states[key] == "PASS"}
    if separate and "FAIL" in states.values():
        ready.clear()
    metrics = report["metrics"]
    if report["eligible"] != sorted(ready) or metrics.keys() != {
            name for name, rule in policy.items() if rule["check"] in ready}:
        raise ValueError("performance eligibility or measurements differ from hard observations")
    if not ready:
        if report["status"] != "NOT_RUN" or report["owners"]:
            raise ValueError("comparison without any eligible check")
        return dict.fromkeys(owners, "FAIL") if separate else {}
    outcomes = {}
    for name, row in metrics.items():
        rule = policy[name]
        if any(row.get(key) != value for key, value in rule.items()):
            raise ValueError("incorrect performance rule")
        if row["status"] == "NOT_APPLICABLE" and separate and rule.get("optional"):
            if not isinstance(row.get("reason"), str) or not row["reason"].strip():
                raise ValueError("missing performance exemption reason")
            continue
        if row["status"] not in ("PASS", "FAIL"):
            raise ValueError("invalid performance observation")
        owner = rule["check"]
        if row["status"] == "FAIL" or owner not in outcomes:
            outcomes[owner] = row["status"]
    if (not outcomes or outcomes != report["owners"]
            or report["status"] != ("FAIL" if "FAIL" in outcomes.values() else "PASS")):
        raise ValueError("inconsistent performance verdict")
    return outcomes


def _weighted(groups, checks, policy, report):
    states = {row["id"]: row["status"] for row in checks if row["gate"]}
    ids = [check for group in groups for check in group.checks]
    if (len(checks) != len({row["id"] for row in checks}) or len(ids) != len(states)
            or set(ids) != states.keys() or not set(states.values()) <= {"PASS", "FAIL"}):
        raise ValueError("incomplete or duplicate test identities")
    outcomes = _performance_verdicts(states, policy, report)
    # Each inline check counts once at its assigned weight. The adapter's checks list
    # remains a record of the hard verdict even when the comparison fails.
    if report and report["strategy"] == "inline":
        states.update(outcomes)
    for group in groups:
        for check in group.checks:
            yield check, states[check], Fraction(group.points, len(group.checks))
    if report and report["strategy"] == "separate":
        for owner in sorted(outcomes):
            yield "perf:" + owner, outcomes[owner], Fraction(PERFORMANCE_POINTS, len(outcomes))


def score_submission(groups, checks, policy, report):
    rows = list(_weighted(groups, checks, policy, report))
    possible = sum(weight for _, _, weight in rows)
    if possible != 100 or any(weight <= 0 for _, _, weight in rows):
        raise ValueError("invalid test weights")
    earned = sum(weight for _, state, weight in rows if state == "PASS")
    ratio = Fraction(earned, possible)
    states = {key: state for key, state, _ in rows}
    details = []
    for group in groups:
        failed = [key for key in group.checks if states[key] != "PASS"]
        total = len(group.checks)
        passed = total - len(failed)
        details.append(dict(name=group.name, possible_points=group.points,
                            points=float(Fraction(group.points * passed, total)),
                            passed=passed, total=total, failed_checks=failed))
    owners = {key[5:]: int(state == "PASS") for key, state, _ in rows if key.startswith("perf:")}
    measured = bool(owners) and report["status"] != "NOT_RUN"
    performance = Fraction(sum(owners.values()), len(owners)) if owners else Fraction()
    status = "SCORED" if measured else "NOT_RUN" if owners else "NOT_APPLICABLE"
    if report and report["strategy"] == "inline":
        owners = {key: int(state == "PASS") for key, state in report["owners"].items()}
        status = "INLINE" if owners else "NOT_RUN"
    return dict(score=float(100 * ratio), partial_score=float(ratio),
                tests=[dict(id=key, status=state, weight=float(weight)) for key, state, weight in rows],
                base_points=float(earned - PERFORMANCE_POINTS * performance), group_scores=details,
                performance_points=float(PERFORMANCE_POINTS * performance), performance_by_check=owners,
                performance_score=float(performance) if measured else None,
                performance_score_status=status)


def unscored(reason):
    return dict(tests=[], score=None, partial_score=None, base_points=None, group_scores=[], performance_score=None,
                performance_points=None, performance_by_check={}, performance_score_status=reason)
