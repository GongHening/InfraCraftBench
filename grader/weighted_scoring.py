"""Reweight verified binary-v3 test outcomes for the weighted-v2 leaderboard.

Only verdicts and the checked capability mapping enter here. Raw task scores,
model identities and the population of runs are intentionally not inputs.
"""
import csv
from fractions import Fraction
from io import StringIO
from pathlib import Path
import runpy


strategy = runpy.run_path(str(Path(__file__).with_name("paired_scoring.py")))["strategy"]
STRICT_POINTS = 20
PERFORMANCE_POINTS = 20


def load_weights(raw, rubric):
    """Bind every functional check to one budget. Validate all 25 tasks up front."""
    groups = {}
    for row in rubric:
        if row["类型"] == "必过":
            key = (row["题号"], row["能力组"])
            groups.setdefault(key, []).append(row["检查项 ID"])

    table = {}
    try:
        rows = csv.reader(StringIO(raw.decode("utf-8-sig")), strict=True)
        if next(rows, None) != ["题号", "能力组", "单项总分", "整组通过分"]:
            raise ValueError("invalid ranking weight header")
        for task, name, individual, complete in rows:
            ids = groups.pop((task, name), None)
            if not ids:
                raise ValueError(f"unknown or duplicate ranking group: {task} {name}")
            individual, complete = int(individual), int(complete)
            if individual <= 0 or individual != complete:
                raise ValueError(f"expected equal positive item and group budgets: {task} {name}")
            table.setdefault(task, {})[name] = (ids, individual, complete)
    except csv.Error as exc:
        raise ValueError(f"invalid ranking weights: {exc}") from exc
    if groups:
        raise ValueError(f"missing ranking group: {next(iter(groups))}")
    for task, budgets in table.items():
        ids = [key for members, _, _ in budgets.values() for key in members]
        total = sum(a + b for _, a, b in budgets.values())
        available = 100 - STRICT_POINTS - (PERFORMANCE_POINTS if strategy(task) == "separate" else 0)
        if total != available or len(ids) != len(set(ids)):
            raise ValueError(f"invalid ranking budget or duplicate checks: {task}")
    return table


def weighted_score(groups, task, outcomes):
    """Split each group's points between its checks and a single joint criterion."""
    tests = []
    components = dict(individual=0, group=0, performance=0, strict=0)
    perf = {k[5:] for k in outcomes if k.startswith("perf:")}
    ids = {key for members, _, _ in groups.values() for key in members}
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
    perf_total = sum(a for members, a, _ in groups.values() if not perf.isdisjoint(members))
    for name, (members, individual, complete) in groups.items():
        for key in members:
            add("individual", name, key, Fraction(individual, len(members)), outcomes[key] == "PASS")
        add("group", name, "group:" + name, complete, all(outcomes[k] == "PASS" for k in members))
        owners = [k for k in members if k in perf]
        if owners:
            weight = Fraction(PERFORMANCE_POINTS * individual, perf_total * len(owners))
            for owner in owners:
                key = "perf:" + owner
                add("performance", name, key, weight, outcomes[key] == "PASS")

    add("strict", None, "strict:" + task, STRICT_POINTS, all(v == "PASS" for v in outcomes.values()))
    return dict(ranking_score=float(sum(components.values())),
                ranking_components={key: float(value) for key, value in components.items()},
                ranking_tests=tests)
