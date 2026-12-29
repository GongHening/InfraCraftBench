"""Collect medians of evaluator observations. No scoring or fallback values here."""
import math
from statistics import median

from common import SEEDS

# Traverse each seed's detail. Local checks wrap evidence in run_check();
# signed plans have exactly one trial per seed.
SOURCES = {
    "deployment_ready_s": ("S8-REG-001", "evidence", "ready_s"),
    "restart_ready_s": ("S8-OPS-001", "evidence", "ready_s"),
    "coordinator_probe_max_s": ("S8-TXN-003", "evidence", "probe_slowest_s"),
    "open_unlink_reclaim_s": ("S8-OUL-001", "evidence", "reclaim_s"),
    "client_lease_release_s": ("S8-GC-003", "evidence", "lease_released_s"),
    "client_cleanup_s": ("S8-GC-003", "evidence", "cleanup_s"),
    "clone_restart_s": ("S8-CLONE-001", "evidence", "restart_s"),
    "clone_publish_s": ("S8-CLONE-002", "evidence", "fault", "first_publish_s"),
    "clone_outage_stat_s": ("S8-CLONE-002", "evidence", "fault", "outage_stat_s"),
    "clone_abandoned_reclaim_s": ("S8-CLONE-002", "evidence", "reclaimed_s", "C"),
    "clone_closed_reclaim_s": ("S8-CLONE-002", "evidence", "reclaimed_s", "A"),
    "clone_removed_reclaim_s": ("S8-CLONE-002", "evidence", "reclaimed_s", "B"),
    "baseline_success_fraction": ("S8-PERF-001", 0, "success_fraction"),
    "baseline_p99_s": ("S8-PERF-001", 0, "p99_s"),
    "failover_success_fraction": ("S8-PERF-002", 0, "success_fraction"),
    "failover_leader_s": ("S8-PERF-002", 0, "leader_s"),
    "failover_empty_run_s": ("S8-PERF-002", 0, "longest_empty_s"),
    "failover_worst_window_p99_s": ("S8-PERF-002", 0, "worst_window_p99_s"),
}


def collect(rows):
    metrics = {}
    for name, (check, *path) in SOURCES.items():
        row = rows.get(check)
        if not row or row["status"] != "PASS":
            continue
        values = []
        for seed in SEEDS:
            try:
                value = row["detail"][str(seed)]
                for key in path:
                    value = value[key]
            except (KeyError, IndexError, TypeError):
                break
            if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
                break
            values.append(value)
        if len(values) == len(SEEDS):
            metrics[name] = median(values)
    return metrics


def diagnostics(rows):
    """Retain workload-specific deep checks and split the first clone reply by outcome."""
    result = {}
    for cid in ("S8-FSCK-001", "S8-FSCK-002", "S8-CLONE-002"):
        row = rows.get(cid, {})
        if row.get("status") != "PASS":
            continue
        for seed in SEEDS:
            try:
                evidence = row["detail"][str(seed)]["evidence"]
            except (KeyError, TypeError):
                continue
            if not isinstance(evidence, dict):
                continue
            elapsed, work = evidence.get("fsck_s"), evidence.get("fsck_workload")
            if isinstance(work, dict) and type(elapsed) in (int, float) and math.isfinite(elapsed) and elapsed >= 0:
                result.setdefault(cid, {}).setdefault("fsck", {})[str(seed)] = dict(work, fsck_s=elapsed)
            fault = evidence.get("fault")
            if cid != "S8-CLONE-002" or not isinstance(fault, dict):
                continue
            outcome, error = fault.get("first_publish"), fault.get("first_errno")
            elapsed = fault.get("first_publish_s")
            if type(elapsed) not in (int, float) or not math.isfinite(elapsed) or elapsed < 0:
                continue
            if outcome == "ok":
                kind = "success"
            elif outcome == "err" and error:
                kind = "explicit_error"
            elif outcome == "info" and error == "ETIMEDOUT":
                kind = "timeout"
            else:
                continue
            replies = result.setdefault(cid, {}).setdefault("first_publish", {})
            replies.setdefault(kind, {})[str(seed)] = {"elapsed_s": elapsed, "errno": error}
    return result
