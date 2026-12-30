"""Extract measurements only from complete, successful, evaluator-owned observations."""
import json
import math
from pathlib import Path

from .matrix_config import STATIC, seeds_for

# A shorter duration counts as this many seconds, for the submission and for the reference. Below it, the moment of a
# poll, the periodic work of Kubernetes and the load of the host decide. SCORING.md lists the same values.
FLOORS = {
    **dict.fromkeys(("stale_start_s", "quota_read_s"), 0.25),
    **dict.fromkeys(("job_drain_s", "adaptive_prefetch_s", "checkpoint_gc_s", "span_export_s"), 1),
    **dict.fromkeys(("deploy_up_s", "deploy_down_s", "adaptive_trainer_s", "adaptive_read_s", "adaptive_update_s"), 10),
}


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
        metrics[name] = max(FLOORS.get(name, 0), (min if direction == "higher" else max)(values))
    return metrics
