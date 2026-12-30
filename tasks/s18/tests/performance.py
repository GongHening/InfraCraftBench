"""Raw measurements from evaluator clocks. The supervisor compares two runs."""
import math
from statistics import median

import schedule


def clean_observations(ends, holds, steps):
    """Keep causal step coverage separate from pause length and throughput."""
    complete = set(ends) == set(range(steps))
    durations = {s: ends[s] - ends[s - 1] for s in ends if s - 1 in ends}
    ordered = complete and all(dt >= 0 for dt in durations.values())
    unaffected = [dt for s, dt in durations.items() if s - 1 not in holds]
    typical = median(unaffected) if unaffected and ordered else None
    pauses = [max(0, durations[s + 1] - typical) for s in holds
              if typical is not None and s + 1 in durations]
    covered = ordered and bool(holds) and all(s + 1 in durations for s in holds)
    elapsed = ends[steps - 1] - ends[1] if ordered and steps > 2 else None
    throughput = (steps - 2) * 6144 * 1_000_000_000 / elapsed if elapsed else None
    return (covered, dict(median_step_ns=typical, pause_ns=pauses,
                          checkpoint_pause_ns=max(pauses) if pauses and covered else None),
            ordered, dict(candidate_steps_2_to_end_ns=elapsed, clean_tokens_per_second=throughput))


def collect(evidence):
    """Median across seeds of the worst covered duration or the clean token rate.

    A partial capture cannot stand in for a complete seed or case set. Writer
    restarts only exist on platforms running a separate checkpoint daemon.
    """
    metrics = {}

    def measure(name, check, kinds):
        needed = {(seed, kind) for seed in schedule.SEEDS for kind in kinds}
        rows = [r for r in evidence.get("S18-" + check, []) if r.get("case") in kinds]
        if len(rows) != len(needed) or {(r.get("seed"), r.get("case")) for r in rows} != needed:
            return
        values = [r.get(name) for r in rows]
        if not all(type(v) in (int, float) and math.isfinite(v) and v >= 0 for v in values):
            return
        metrics[name] = median(max(r[name] for r in rows if r["seed"] == seed) for seed in schedule.SEEDS)

    measure("start_ns", "OPS-001", (None,))
    measure("stop_ns", "OPS-001", (None,))
    measure("terminal_drain_ns", "DET-003", set.intersection(*(set(schedule.cases(seed)) for seed in schedule.SEEDS)))
    measure("checkpoint_pause_ns", "ASY-001", ("clean",))
    measure("clean_tokens_per_second", "PRF-001", ("clean",))
    measure("writer_restart_ns", "CKP-005", ("kill_daemons",))
    # The evaluator holds a write of a killed rank for seconds in kill_save, which would hide the platform's own time.
    measure("rank_rejoin_ns", "REC-002", ("retention", "stripe_fallback"))
    measure("resize_ns", "RSH-001", ("reshard", "resize_inflight"))
    measure("stripe_resize_ns", "XOR-002", ("stripe_import",))
    measure("stripe_recovery_ns", "XOR-003", ("stripe_fallback",))
    return metrics


def exemptions(evidence, metrics):
    """A partial seed set or a missing restart observation never proves absence."""
    rows = [row for row in evidence.get("S18-CKP-005", []) if row.get("case") == "kill_daemons"]
    if ("writer_restart_ns" not in metrics and len(rows) == len(schedule.SEEDS)
            and {row.get("seed") for row in rows} == set(schedule.SEEDS)
            and all(row.get("status") == "PASS" and row.get("writer_absence_verified") is True
                    and "writer_restart_ns" in row and row["writer_restart_ns"] is None for row in rows)):
        return {"writer_restart_ns": "No separate checkpoint writer on any probed worker across all seeds."}
    return {}
