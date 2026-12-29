# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Reduce observed X2 durations without any machine-speed cutoff."""
import math

from common import Incomplete, NS, need, require


def duration_s(record):
    """The native driver owns both timestamps and its watchdog."""
    need(not record.get("timed_out") and not record.get("timeout_expired"),
         "command exceeded the collection watchdog")
    start, end = record.get("start_ns"), record.get("end_ns")
    need(type(start) is int and type(end) is int and 0 <= start <= end,
         "missing or reversed command clock")
    return (end - start) / NS


def valid_number(value):
    return type(value) in (int, float) and value >= 0 and math.isfinite(value)


def observed_p99(value):
    # Failed calls remain at +infinity in the percentile population. They cannot
    # be discarded or replaced by a sentinel duration.
    require(value != math.inf, "no successful response at the required percentile")
    need(valid_number(value), "invalid latency measurement")
    return value


def load_coverage(case, purposes, windows):
    """Count real exchange overlap, including retries, once per logical operation."""
    ops = [op for op in case.ops.values() if op.purpose in purposes]
    attempts = [case.attempts(op) for op in ops]
    return {
        "operations": len(ops),
        "unobserved": sum(not group for group in attempts),
        "retries": sum(max(0, len(group) - 1) for group in attempts),
        "overlapping": sum(any(x.start < end and x.end > start and x.start < x.end
                               for x in group for start, end in windows if start < end) for group in attempts),
        "windows_ns": windows,
    }


def reduce_windows(windows):
    """Three rows of paired percentiles. None denotes an unobservable window."""
    need(len(windows) == 3, "three measurement windows required")
    rows = [row for row in windows if row is not None]
    need(len(rows) >= 2, "fewer than two windows with complete schedule and send records")
    keys = set(rows[0])
    need(keys and all(set(row) == keys and all(valid_number(v) or v == math.inf
                                               for v in row.values()) for row in rows),
         "inconsistent measurement windows")
    good = [row for row in rows if all(math.isfinite(v) for v in row.values())]
    require(len(rows) - len(good) < 2, "two windows lacked successful responses at p99")
    need(len(good) >= 2, "fewer than two jointly measured windows")
    return {key: sorted(row[key] for row in good)[1] for key in sorted(keys)}


def aggregate(specs, declared, rows):
    """Use the worst seed and require an unambiguous terminal observation per seed."""
    metrics = {}
    for key, spec in specs.items():
        check = spec["check"]
        seeds = declared[check]
        selected = [row for row in rows if row["id"] == check]
        if not seeds or len(selected) != len(seeds) or {r["seed"] for r in selected} != set(seeds):
            continue
        values = [r["detail"].get(key) for r in selected
                  if r["status"] == "PASS" and isinstance(r["detail"], dict)]
        if len(values) == len(seeds) and all(valid_number(value) for value in values):
            metrics[key] = (max if spec["direction"] == "lower" else min)(values)
    return metrics
