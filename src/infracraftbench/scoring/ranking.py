"""Leaderboard score weighted-v2: reweight the verified binary-v3 test outcomes of a task.

Only verdicts and the checked capability groups enter here. Raw task scores,
model identities and the population of runs are intentionally not inputs.
"""
from fractions import Fraction
import json

from .comparison import strategy
from .rubric import PERFORMANCE_POINTS, unique_keys

STRICT_POINTS = 20


def load_weights(raw, rubrics):
    """Bind reporting/ranking.json to the rubric groups of all tasks.

    A group's points are awarded twice: split between its checks, and once more if all of them pass.
    """
    weights = json.loads(raw, object_pairs_hook=unique_keys)
    if not isinstance(weights, dict) or weights.keys() != rubrics.keys():
        raise ValueError("ranking weights must cover exactly the tasks with a rubric")
    return {task: bind_weights(task, weights[task], groups) for task, groups in rubrics.items()}


def bind_weights(task, points, groups):
    """Check one task against its official weights without opening other tasks."""
    if not isinstance(points, dict) or points.keys() != {group.name for group in groups}:
        raise ValueError(f"ranking groups differ from the rubric: {task}")
    if any(type(value) is not int or value <= 0 for value in points.values()):
        raise ValueError(f"ranking weights must be positive integers: {task}")
    available = 100 - STRICT_POINTS - (PERFORMANCE_POINTS if strategy(task) == "separate" else 0)
    if 2 * sum(points.values()) != available:
        raise ValueError(f"invalid ranking budget: {task}")
    return {group.name: (group.checks, points[group.name]) for group in groups}


def weighted_score(groups, task, outcomes):
    """Split each group's points between its checks and a single joint criterion."""
    tests = []
    components = dict(individual=0, group=0, performance=0, strict=0)
    perf = {k[5:] for k in outcomes if k.startswith("perf:")}
    ids = {key for members, _ in groups.values() for key in members}
    if (not perf <= ids or set(outcomes) != ids | {"perf:" + k for k in perf}
            or bool(perf) != (strategy(task) == "separate") or not set(outcomes.values()) <= {"PASS", "FAIL"}):
        raise ValueError(f"invalid ranking inputs: {task}")

    def add(kind, name, key, weight, passed):
        if passed:
            components[kind] += weight
        tests.append(dict(kind=kind, group=name, id=key, weight=float(weight),
                          status="PASS" if passed else "FAIL"))

    # Optional exemptions have already been removed by performance_statuses.
    # More metrics on a check do not multiply that check's budget.
    perf_total = sum(points for members, points in groups.values() if not perf.isdisjoint(members))
    for name, (members, points) in groups.items():
        for key in members:
            add("individual", name, key, Fraction(points, len(members)), outcomes[key] == "PASS")
        add("group", name, "group:" + name, points, all(outcomes[k] == "PASS" for k in members))
        owners = [k for k in members if k in perf]
        if owners:
            weight = Fraction(PERFORMANCE_POINTS * points, perf_total * len(owners))
            for owner in owners:
                key = "perf:" + owner
                add("performance", name, key, weight, outcomes[key] == "PASS")

    add("strict", None, "strict:" + task, STRICT_POINTS, all(v == "PASS" for v in outcomes.values()))
    return dict(ranking_score=float(sum(components.values())),
                ranking_components={key: float(value) for key, value in components.items()},
                ranking_tests=tests)
