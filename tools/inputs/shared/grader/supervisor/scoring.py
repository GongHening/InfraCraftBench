"""Dual-v1 submission scores. Strict verdicts remain the supervisor's responsibility."""
from __future__ import annotations

import csv
from dataclasses import dataclass
from fractions import Fraction
import io
import math
from pathlib import Path

from . import performance

RUBRIC_VERSION = "dual-v1"
RUBRIC_PATH = Path(__file__).with_name("rubric-v1.csv")
TASKS = frozenset("""
    F1-D2 F1-D3 F1-D4 F1-D5 F2-D2 F2-D3 F2-D4 F3-D2 F3-D3
    S1 S2 S3 S5 S8 S9 S11 S12 S13 S14 S18 S19 S20 X2 X3 X5
""".split())
PERFORMANCE_POINTS = 20


@dataclass(frozen=True)
class Group:
    name: str
    points: int
    checks: tuple[str, ...]


def _names(column):
    names = column.split(" | ") if column else []
    if len(set(names)) != len(names):
        raise ValueError("duplicate performance metric in rubric")
    return set(names)


def rubric_for(profile, policy, data: bytes) -> list[Group]:
    """Check the published table against this task's authoritative profile and policy."""
    task = profile["task"]
    gates = {row["id"]: row["gate"] for row in profile["checks"]}
    owners = {rule["check"] for rule in policy.values()}
    paired = task.startswith(("S", "X"))
    if paired != bool(policy):
        raise ValueError(f"{task} performance policy disagrees with rubric")
    groups = {}
    budgets = {}
    seen = set()
    try:
        rows = csv.DictReader(io.StringIO(data.decode("utf-8-sig")), strict=True)
        for row in rows:
            if row["题号"] != task:
                continue
            check, name = row["检查项 ID"], row["能力组"]
            if (check in seen or check not in gates or not name or None in row
                    or row["类型"] != ("必过" if gates[check] else "诊断")):
                raise ValueError(f"unexpected, repeated or misclassified rubric check: {check}")
            seen.add(check)
            points, count = int(row["组分值（百分制）"]), int(row["组内必过项数"])
            if gates[check]:
                if (min(points, count) <= 0
                        or budgets.setdefault(name, (points, count)) != (points, count)):
                    raise ValueError(f"inconsistent rubric budget: {name}")
                groups.setdefault(name, []).append(check)
            elif points or count:
                raise ValueError(f"weighted diagnostic: {check}")

            rules = {m: r for m, r in policy.items() if r["check"] == check}
            if (int(row["性能指标数"]) != len(rules)
                    or _names(row["越高越好"]) != {m for m, r in rules.items() if r["direction"] == "higher"}
                    or _names(row["越低越好"]) != {m for m, r in rules.items() if r["direction"] == "lower"}
                    or _names(row["双方均不适用时才免比"]) != {m for m, r in rules.items() if r.get("optional")}):
                raise ValueError(f"performance policy disagrees with rubric: {check}")
            # The two per-check columns are rounded for readers, never added up for scoring.
            base = Fraction(points, count) if gates[check] else 0
            cap = Fraction(PERFORMANCE_POINTS, len(owners)) if rules else 0
            if (abs(Fraction(row["本项基础满分"]) - base) > Fraction(1, 10**9)
                    or abs(Fraction(row["本项性能满分（全部适用时）"]) - cap) > Fraction(1, 10**9)):
                raise ValueError(f"inconsistent per-check weight: {check}")
    except (csv.Error, TypeError, KeyError, AttributeError, ZeroDivisionError) as exc:
        raise ValueError(f"invalid {task} rubric: {exc}") from exc
    if seen != gates.keys():
        raise ValueError(f"incomplete rubric for {task}")
    if any(len(checks) != budgets[name][1] for name, checks in groups.items()):
        raise ValueError(f"wrong rubric group size for {task}")
    if sum(p for p, _ in budgets.values()) != 100 - (PERFORMANCE_POINTS if paired else 0):
        raise ValueError(f"wrong rubric budget for {task}")
    return [Group(name, budgets[name][0], tuple(ids)) for name, ids in groups.items()]


def unscored(reason):
    return dict(partial_score=None, base_points=None, group_scores=[], performance_score=None,
                performance_points=None, performance_by_check={}, performance_score_status=reason)


def _ratio(value):
    # Keep an arbitrarily close miss distinguishable from a pass after JSON serialization.
    return 1.0 if value == 1 else min(float(value), math.nextafter(1.0, 0.0))


def score_submission(groups, native, report, strict_status):
    """Use the verified native checks, before paired performance can flip a passing gate."""
    if (strict_status not in ("PASS", "FAIL") or not native["complete"] or not native["score_valid"]
            or native["status"] not in ("PASS", "FAIL")):
        raise ValueError("only complete valid submissions can be scored")
    states = {row["id"]: row["status"] for row in native["checks"] if row["gate"]}
    if (states.keys() != {check for group in groups for check in group.checks}
            or not set(states.values()) <= {"PASS", "FAIL"}):
        raise ValueError("incomplete mandatory observations")
    base = Fraction()
    details = []
    for group in groups:
        failed = [check for check in group.checks if states[check] != "PASS"]
        total = len(group.checks)
        passed = total - len(failed)
        earned = Fraction(group.points * passed, total)
        base += earned
        details.append(dict(name=group.name, possible_points=group.points, points=float(earned),
                            passed=passed, total=total, failed_checks=failed))

    owners = {}
    ratio = None
    weighted = Fraction()
    reason = "NOT_APPLICABLE"
    if report is not None:
        if native["status"] == "FAIL" and report["status"] == "NOT_RUN":
            reason = "NOT_RUN"
        elif native["status"] == "PASS" and report["status"] == strict_status:
            owners = performance.owner_scores(report["metrics"])
            ratio = sum(owners.values()) / len(owners)
            weighted = PERFORMANCE_POINTS * ratio
            reason = "SCORED"
        else:
            raise ValueError("missing or inconsistent comparison for submission")
    score = (base + weighted) / 100
    if not 0 <= score <= 1 or (score == 1) != (strict_status == "PASS"):
        raise ValueError("partial score conflicts with strict verdict")
    points = float(weighted)
    if points == PERFORMANCE_POINTS and weighted < PERFORMANCE_POINTS:
        points = math.nextafter(points, 0.0)
    return dict(partial_score=_ratio(score), base_points=float(base), group_scores=details,
                performance_score=None if ratio is None else _ratio(ratio),
                performance_points=points, performance_score_status=reason,
                performance_by_check={owner: _ratio(value) for owner, value in owners.items()})
