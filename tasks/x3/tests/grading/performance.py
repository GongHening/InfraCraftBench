"""Extract measurements only from complete, successful, evaluator-owned observations."""
import json
import math
from pathlib import Path

from .matrix_config import STATIC, seeds_for


def performance_metrics(profile, checks):
    metrics = {}
    definitions = json.loads((Path(__file__).resolve().parents[1] / "performance.json").read_bytes())
    gates = {c["id"] for c in profile["checks"] if c["gate"]}
    by_id = {c["id"]: c for c in checks}
    if len(by_id) != len(checks):
        return metrics
    for name, definition in definitions.items():
        check = definition["check"]
        direction = definition["direction"]
        if check not in gates or direction not in ("higher", "lower"):
            raise ValueError(f"invalid X3 performance definition: {name}")
        row = by_id.get(check, {})
        seeds = [0] if check in STATIC else list(seeds_for(profile))
        runs = row.get("seeds", [])
        if (row.get("status") != "PASS" or row.get("gate") is not True
                or [run.get("seed") for run in runs] != seeds
                or any(run.get("status") != "PASS" for run in runs)):
            continue
        values = [run["observation"].get(name) for run in runs if isinstance(run.get("observation"), dict)]
        if len(values) != len(seeds) or any(type(v) not in (int, float) or not 0 <= v < math.inf for v in values):
            continue
        # Every seed has to complete. Compare the worst measurement of this profile.
        metrics[name] = (min if direction == "higher" else max)(values)
    return metrics
