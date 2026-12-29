"""The capability groups of a task and their points, from tasks/<id>/tests/rubric.json.

profile.json owns the check IDs and performance.json the metrics. The rubric only assigns points.
"""
from __future__ import annotations

from dataclasses import dataclass
import json

from . import comparison

RUBRIC_VERSION = "binary-v3"
PERFORMANCE_POINTS = 20
TASKS = tuple(sorted(comparison.STRATEGIES, key=lambda task: (task[0], task[1:].zfill(3))))


@dataclass(frozen=True)
class Group:
    name: str
    points: int
    checks: tuple[str, ...]


def unique_keys(pairs):
    """Use as object_pairs_hook: a repeated JSON key is an error, not an override."""
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def parse_rubric(raw: bytes) -> list[Group]:
    data = json.loads(raw, object_pairs_hook=unique_keys)
    if not isinstance(data, dict) or set(data) != {"groups"} or not isinstance(data["groups"], list):
        raise ValueError("a rubric must be an object with a list of groups")
    groups = []
    for row in data["groups"]:
        if not isinstance(row, dict) or set(row) != {"name", "points", "checks"}:
            raise ValueError("a rubric group needs exactly name, points and checks")
        name, points, checks = row["name"], row["points"], row["checks"]
        if not isinstance(name, str) or not name.strip() or type(points) is not int or points <= 0:
            raise ValueError(f"invalid name or points of rubric group {name!r}")
        if not isinstance(checks, list) or not checks or any(not isinstance(check, str) for check in checks):
            raise ValueError(f"rubric group {name!r} needs a list of check IDs")
        groups.append(Group(name, points, tuple(checks)))
    checks = [check for group in groups for check in group.checks]
    if len({group.name for group in groups}) != len(groups) or len(set(checks)) != len(checks):
        raise ValueError("a rubric must not repeat a group or a check")
    return groups


def rubric_for(profile, policy, raw: bytes) -> list[Group]:
    """Require one group for every required check, and the point budget of the task's strategy."""
    task = profile["task"]
    groups = parse_rubric(raw)
    required = {row["id"] for row in profile["checks"] if row["gate"]}
    if {check for group in groups for check in group.checks} != required:
        raise ValueError(f"the {task} rubric must list exactly the required checks of profile.json")
    strategy = comparison.strategy(task)
    if (strategy != "none") != bool(policy):
        raise ValueError(f"{task} performance policy disagrees with its strategy")
    budget = 100 - (PERFORMANCE_POINTS if strategy == "separate" else 0)
    if sum(group.points for group in groups) != budget:
        raise ValueError(f"the {task} rubric must award {budget} points")
    return groups
