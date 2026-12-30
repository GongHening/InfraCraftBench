"""Reduction of the observations of the trial seeds to one value per metric."""
import json
import math
from pathlib import Path


def measurements(by_check, seeds):
    """Keep the worst observed seed for each metric, as correctness holds for every seed.

    A missing value is never a zero, and a check that did not pass on every seed yields no value.
    """
    rules = json.loads((Path(__file__).resolve().parents[1] / "performance.json").read_text())
    out = {}
    for name, rule in rules.items():
        rows = by_check.get(rule["check"], {})
        if any(seed not in rows or rows[seed][0] != "PASS" for seed in seeds):
            continue
        values = [rows[seed][1].get(name) for seed in seeds]
        if values and all(type(v) in (float, int) and math.isfinite(v) and v >= 0 for v in values):
            out[name] = (max if rule["direction"] == "lower" else min)(values)
    return out
