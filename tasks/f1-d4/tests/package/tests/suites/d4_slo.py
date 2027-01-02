# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""A WL-F1-B sample addressed only to the leader."""

import hashlib
import json
from pathlib import Path
import random

from native_grader.context import Inconclusive
# early_stopping_pass is the grader rule (native_grader.stats) that the A suite already uses through
# its own _common module; suites may import only from the suite directory.
from _b2_load import exact_bound, verify_keys
from _common import early_stopping_pass
from _d4_helpers import Client, LeaderObserver, Ledger, initial, response_ok, write_json


def assess_summary(ctx, summary, threshold):
    """WL-F1-B loads every key, never deletes and targets only the leader."""
    classes = summary["classes"]
    ctx.check(set(classes) == {"GET", "PUT"}, "unexpected WL-F1-B operation mix")
    ctx.check(summary["workload"] == "WL-F1-B" and summary["seed"] == ctx.seed
              and summary["connections"] == 64 and summary["load_phase_s"] > 0,
              "wrong workload, seed, connections or missing preload")
    ctx.check(summary["broken_connections"] == 0, "broken WL-F1-B connection")
    ctx.check(sum(c["count"] for c in classes.values()) == summary["measured"], "WL-F1-B count mismatch")
    legacy, metrics = {}, {}
    for op, stats in classes.items():
        ctx.check(summary["thresholds_ms"][op] == threshold, "wrong diagnostic threshold")
        n, over = stats["count"], stats["exceed"]
        ctx.check(type(n) is int and n > 0 and type(over) is int and 0 <= over <= n, "invalid exceed count")
        legacy[op] = {"threshold_ms": threshold, "count": n, "exceed": over, "pass": early_stopping_pass(n, over)}
    ctx.note("absolute_slo", legacy)
    for op, stats in classes.items():
        ctx.check(stats["wrong"] == stats["timeouts"] == 0 and stats["statuses"].get("OK") == stats["count"],
                  op + " must succeed on the preloaded keyspace")
        bound = exact_bound(ctx, stats)
        ctx.check((bound <= threshold * 1e6) == legacy[op]["pass"], op + " latency bound contradicts exceed count")
        metrics["b_" + op.lower() + "_p99_ns"] = bound
    return metrics


def verify_workload(ctx, summary, leader):
    key, version = summary.get("put_witness_key"), summary.get("put_witness_version")
    ctx.check(isinstance(key, str) and len(key) == 16 and key.startswith("k")
              and key.isascii() and key[1:].isdigit() and int(key[1:]) < 1000000
              and type(version) is int and version >= 2, "missing WL-F1-B PUT evidence")
    # This native check has no automatic leader rebinding. Start at the
    # leader and use the protocol's redirects for the post-load reads.
    with Client(ctx, first=leader) as client:
        r = response_ok(ctx, client.get(key.encode("ascii")), "read back WL-F1-B PUT")
        ctx.check(r["Version"] >= version and len(r["Value"]) == 1024, "acknowledged WL-F1-B write lost")
        verify_keys(ctx, summary, client.get)
        for i in random.Random(ctx.seed).sample(range(1000000), 16):
            r = response_ok(ctx, client.get(f"k{i:015d}".encode("ascii")), "read back WL-F1-B preload")
            ctx.check(r["Version"] >= 1 and len(r["Value"]) == 1024, "invalid WL-F1-B readback")


def leader_latency(ctx):
    leader, members = initial(ctx)
    ctx.check(len(members) == 3, "WL-F1-B requires exactly three members")
    ledger = Ledger(ctx, "slo-ledger")
    with Client(ctx, first=leader) as client:
        ledger.add(client, 4)
    endpoints = ctx.out / "leader-endpoints.json"
    endpoints.write_text(json.dumps({"services": {"kv": [ctx.node_addr(leader)]}}))
    result_path = ctx.out / "wl-b.summary.json"
    rate = ctx.cal.get("rate_B", 4000)
    threshold = ctx.cal.get("p99_B_ms", 15)
    window = ctx.cal["fast_load_window_s"]
    warmup = ctx.cal["fast_load_warmup_s"]
    args = ["idload", "run", "--verify-keys", "--kvp", ctx.kvp_json(), "--endpoints", str(endpoints),
            "--workload", ctx.workload("WL-F1-B"), "--rate", str(rate),
            "--slo", f"GET={threshold},PUT={threshold}", "--window", str(window), "--warmup", str(warmup),
            "--seed", str(ctx.seed), "--out", str(result_path)]
    observer = LeaderObserver(ctx, members, leader)
    try:
        result = ctx.tool(args, timeout=1800)
    finally:
        observer.stop.set()
        observer.future.result()
        observer.pool.shutdown(wait=True)
        write_json(ctx, "slo-leaders.json", observer.rows)
    # The public run tool cannot follow a new leader. Avoid blaming a legal
    # unsolicited leadership change for a workload no longer sent to its leader.
    changes = [row for row in observer.rows if any(v and v.get("role") == "leader" and n != leader
                                                  for n, v in row[1].items())]
    if changes:
        raise Inconclusive("leader changed during fixed-endpoint idload run; WL-F1-B precondition no longer held")
    ctx.check(result.returncode == 0, "idload run failed: " + result.stderr[-500:])
    if not result_path.exists():
        raise Inconclusive("idload did not write a summary")
    summary = json.loads(result_path.read_text())
    ctx.note("wl_b_summary", summary)
    if not summary.get("loader_ok"):
        raise Inconclusive("idload self-check failed: " + str(summary.get("loader_problems")))
    ctx.check(summary["window_s"] == window and summary["warmup_s"] == warmup, "wrong workload window")
    ctx.check(summary["rate"] == rate, "wrong offered rate")
    # Poisson variation is allowed; this is a broad non-vacuity guard, not an
    # extra throughput SLO. It catches empty/truncated tool output.
    ctx.check(summary["measured"] >= rate * window * 0.8, "too few measurements for the sampled workload")
    metrics = assess_summary(ctx, summary, threshold)
    verify_workload(ctx, summary, leader)
    ledger.verify()
    plan = {k: summary[k] for k in ("workload", "seed", "rate", "warmup_s", "window_s", "connections")}
    plan.update(target="leader", members=len(members),
                workload_sha256=hashlib.sha256(Path(ctx.workload("WL-F1-B")).read_bytes()).hexdigest(),
                scheduled={op: stats["count"] for op, stats in summary["classes"].items()})
    ctx.note("performance_workload", plan)
    ctx.note("performance_metrics", metrics)
