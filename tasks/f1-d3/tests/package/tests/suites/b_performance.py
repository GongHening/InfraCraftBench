# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Both WL-F1-W tests require throughput and PUT p99 to pass in the same run.

Absolute speed thresholds are diagnostic. The paired grader compares
the two measurements together after the functional checks pass.
"""

import hashlib
import json
import random
import time
from pathlib import Path

from native_grader.context import Inconclusive

from _b2_load import verify_put_witness
from _b_helpers import (Ledger, ToolProcess, blob, latency_bound_ns, load_args, load_summary,
                        observation_only, ok, server_kw, snapshot, tool_run, until)


def _loaded_samples(ctx):
    # WL-F1-A's completed load phase acknowledged every one of these keys.
    # NOT_FOUND is legal for the general workload, but not for this known set.
    with ctx.connect() as c:
        for i in [0, 999999] + random.Random(ctx.seed).sample(range(1000000), 14):
            r = ok(ctx, c.get(f"k{i:015d}".encode()), "loaded workload key")
            ctx.check(len(r["Value"]) == 1024 and r["Version"] >= 1,
                      "workload key has invalid value/version")


def _write_workload(ctx, measure):
    # A fresh default inventory selects sync=always (deploy.md Section 3).
    sentinel = Ledger(ctx)
    with ctx.connect() as c:
        sentinel.put(c, sentinel.key(0), blob(ctx.seed, "throughput-sentinel", 1024))
    window = ctx.cal.get("fast_write_window_s", 120)
    warmup = ctx.cal.get("fast_load_warmup_s", 30)
    summary = tool_run(ctx, f"writes-{measure}", "WL-F1-W", slo=f"PUT={ctx.cal['p99_W_ms']}",
                       window=window, warmup=warmup, verify_keys=True)
    sentinel.verify()
    with ctx.connect() as c:
        page = ok(ctx, c.scan(b"k", b"l", limit=16), "written workload range")
        ctx.check(bool(page["Entries"]), "acknowledged workload PUTs created no live keys")
        ctx.check(all(len(e["Value"]) == 1024 and e["Version"] >= 1 for e in page["Entries"]),
                  "written workload range has invalid values/versions")
    return summary


def _workload_plan(ctx, summary, *, snapshot_load=False):
    name = "WL-F1-A" if snapshot_load else "WL-F1-W"
    window = (ctx.cal.get("fast_snapshot_window_s", ctx.cal["snapshot_window_s"]) if snapshot_load
              else ctx.cal.get("fast_write_window_s", 120))
    warmup = ctx.cal.get("fast_load_warmup_s", 60 if snapshot_load else 30)
    plan = dict(workload=name, seed=ctx.seed, connections=64, window_s=window,
                warmup_s=warmup, rate=ctx.cal["rate_A"] if snapshot_load else 0)
    # WL-F1-W has no preload. The snapshot scenario fills separately.
    ctx.check(all(summary.get(k) == v for k, v in plan.items()) and summary["load_phase_s"] == 0,
              "wrong load plan, seed or measurement window")
    if not summary["loader_ok"]:
        raise Inconclusive("idload scheduling self-check failed")
    if not snapshot_load and summary["broken_connections"]:
        raise Inconclusive("idload closed-loop latency omits requests on broken connections")
    ctx.check(summary["broken_connections"] == 0, "broken connection during the load")
    classes = summary["classes"]
    ctx.check(set(classes) == ({"GET", "PUT"} if snapshot_load else {"PUT"})
              and sum(data["count"] for data in classes.values()) == summary["measured"],
              "incomplete idload measurement")
    for op, data in classes.items():
        ctx.check(data["wrong"] == 0 and not data["statuses"].get("WRONG_RESPONSE"),
                  f"{op} returned invalid data")
    plan.update(scenario="snapshot" if snapshot_load else "synchronous-writes",
                workload_sha256=hashlib.sha256(Path(ctx.workload(name)).read_bytes()).hexdigest(),
                sync="always", max_in_flight_per_connection=128 if snapshot_load else 16)
    # Only open-loop arrivals are predetermined. Closed-loop completions and
    # the actual number of snapshots depend on the implementation.
    if snapshot_load:
        plan.update(scheduled={op: data["count"] for op, data in classes.items()},
                    preloaded_keys=1000000, snapshot_start_s=0, snapshot_after_reply_s=5)
    return plan


def _judge_write_run(ctx, summary):
    plan = _workload_plan(ctx, summary)
    required = ctx.cal["w_min_ops"]
    successful_rate = summary["classes"]["PUT"]["statuses"].get("OK", 0) / summary["window_s"]
    ctx.note("write_throughput", {"successful_per_second": successful_rate,
                                  "required_per_second": required, "summary": summary})
    ctx.note("absolute_slo", {"PUT_ops_s": {"threshold_ops_s": required, "observed_ops_s": successful_rate,
                                            "pass": successful_rate >= required}})
    latency = latency_bound_ns(ctx, summary, "PUT", ctx.cal["p99_W_ms"])
    verify_put_witness(ctx, summary, preloaded=False)
    ctx.note("performance_workload", plan)
    ctx.note("performance_metrics", {"w_put_ops_s": successful_rate, "w_put_p99_ns": latency})


@observation_only
def synchronous_throughput(ctx):
    summary = _write_workload(ctx, "throughput")
    _judge_write_run(ctx, summary)


@observation_only
def synchronous_latency(ctx):
    summary = _write_workload(ctx, "latency")
    _judge_write_run(ctx, summary)
    ctx.note("write_summary", summary)


def _load_clock(ctx, run, path, window, launched, warmup):
    # idload publishes this atomically in CLOCK_MONOTONIC nanoseconds after
    # dialing, before warm-up. Launch time is not a measurement boundary.
    ctx.wait_until(lambda: path.exists() or run.done(), timeout=900, interval=0.02)
    try:
        clock = json.loads(path.read_text())
        start, end = clock["start_ns"], clock["end_ns"]
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise Inconclusive("missing or malformed idload measurement clock") from exc
    now = time.monotonic_ns()
    if (type(start) is not int or type(end) is not int or end - start != window * 10**9
            or start < launched + warmup * 10**9 or not now <= start <= now + 900 * 10**9):
        raise Inconclusive("invalid or late idload measurement clock")
    return start, end


def _snapshot_evidence(ctx, replies, start, end, pre_index, target):
    completed = [r for r in replies if r["status"] == 200]
    inside = [r for r in completed if start <= r["sent_ns"] <= r["completed_ns"] < end]
    ctx.note("snapshot_overlap", {"start_ns": start, "end_ns": end, "requests": len(replies),
                                  "completed_in_window": len(inside), "pre_index": pre_index})
    # One successful snapshot cannot excuse a dropped request: it would
    # reduce the work of this response-paced schedule (admin.yaml).
    ctx.check(all(r["status"] in (200, 409) for r in replies), "snapshot request went unanswered")
    if not inside:
        raise Inconclusive("no requested snapshot was observed completing in the measurement window")
    ctx.check(all(isinstance(r["body"], dict) and type(r["body"].get("snapshot_index")) is int
                  for r in completed), "snapshot 200 lacks integer snapshot_index")
    indices = [r["body"]["snapshot_index"] for r in completed]
    ctx.check(indices == sorted(indices) and indices[0] >= pre_index
              and max(r["body"]["snapshot_index"] for r in inside) > pre_index,
              "no advancing snapshot_index during measured load")
    # Read the same member as the premeasurement snapshot, after the
    # observability quiescence interval. Automatic snapshots may add more.
    until(ctx, time.monotonic() + 2)
    if server_kw(ctx) != target:
        raise Inconclusive("snapshot member changed during the load")
    before = ctx.notes["premeasurement_snapshot"]["counter_after"]
    after = ctx.metrics().get(ctx.metric_name("snapshots_total"))
    final_index = ctx.admin_stats().get("snapshot_index")
    ctx.note("snapshot_persistence", {"counter_before": before, "counter_after": after,
                                      "completed": len(completed), "final_index": final_index})
    ctx.check(after is not None and after >= before + len(completed)
              and type(final_index) is int and final_index >= max(indices),
              "successful snapshots not reflected in snapshot counter and index")


@observation_only
def snapshot_latency(ctx):
    # The separate named load phase uses the same seed and value pool as
    # the following --no-load-phase invocation.
    versions = Path(ctx.out) / "snapshot-fill.versions"
    versions.unlink(missing_ok=True)
    fill = tool_run(ctx, "snapshot-fill", "WL-F1-A", fill=True, load_versions=versions)
    ctx.check(fill["filled_keys"] == 1000000, "snapshot workload load phase was incomplete")
    _loaded_samples(ctx)
    pre_index = snapshot(ctx, 1000000, "premeasurement_snapshot")
    warmup = ctx.cal.get("fast_load_warmup_s", 60)
    window = ctx.cal.get("fast_snapshot_window_s", ctx.cal["snapshot_window_s"])
    bound = ctx.cal["p99_snp_ms"]
    args = load_args(ctx, "snapshot-load", "WL-F1-A", rate=ctx.cal["rate_A"], window=window,
                     warmup=warmup, no_load=True, slo=f"PUT={bound}", verify_keys=True, load_versions=versions)
    target = server_kw(ctx)
    path = Path(ctx.out) / "snapshot-window.json"
    path.unlink(missing_ok=True)
    args.extend(["--window-clock", str(path)])
    launched = time.monotonic_ns()
    replies = []
    with ToolProcess(ctx, "snapshot-generator", args) as run:
        start, end = _load_clock(ctx, run, path, window, launched, warmup)
        next_at = start
        while next_at < end:
            until(ctx, next_at / 1e9)
            sent = time.monotonic_ns()
            if run.done() or sent >= end:
                break
            if sent < next_at:
                continue
            code, body, _ = ctx.admin("POST", "/snapshot", timeout=120, **target)
            finished = time.monotonic_ns()
            replies.append({"sent_ns": sent, "completed_ns": finished,
                            "sent_after_launch_s": (sent - launched) / 1e9,
                            "completed_after_launch_s": (finished - launched) / 1e9,
                            "status": code, "body": body})
            ctx.check(code in (0, 200, 409), f"snapshot under load returned unexpected HTTP status {code}")
            next_at = finished + 5 * 10**9
        summary = load_summary(ctx, "snapshot-load", run.result(900))
    ctx.note("snapshot_requests", replies)
    ctx.note("snapshot_load_summary", summary)
    if (summary.get("measurement_start_ns"), summary.get("measurement_end_ns")) != (start, end):
        raise Inconclusive("idload measurement window changed between launch and summary")
    plan = _workload_plan(ctx, summary, snapshot_load=True)
    # Preloaded data has neither deletes nor TTL. Every GET must succeed.
    gets = summary["classes"]["GET"]
    ctx.check(gets["count"] > 0 and gets["statuses"] == {"OK": gets["count"]} and gets["timeouts"] == 0,
              "GET during snapshots did not return a loaded value for every request")
    _snapshot_evidence(ctx, replies, start, end, pre_index, target)
    latency = latency_bound_ns(ctx, summary, "PUT", bound)
    _loaded_samples(ctx)
    verify_put_witness(ctx, summary)
    ctx.note("performance_workload", plan)
    ctx.note("performance_metrics", {"snapshot_put_p99_ns": latency})
