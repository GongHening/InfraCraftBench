# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Both WL-F1-W tests require throughput and PUT p99 to pass in the same run.

REQ-F1-SLO-003 requires at least two passing runs out of three. Thresholds
and rates come from ctx.cal at the current depth, including F1-D4.
"""

import random
import time

from cbtools.grader.context import Inconclusive

from _b_helpers import (Ledger, ToolProcess, blob, latency_ok, load_args, load_summary,
                      ok, server_kw, snapshot, tool_run, until)

from _b_helpers import observation_only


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
    summary = tool_run(ctx, f"writes-{measure}", "WL-F1-W", slo=f"PUT={ctx.cal['p99_W_ms']}", window=120,
                       warmup=30)
    sentinel.verify()
    with ctx.connect() as c:
        page = ok(ctx, c.scan(b"k", b"l", limit=16), "written workload range")
        ctx.check(bool(page["Entries"]), "acknowledged workload PUTs created no live keys")
        ctx.check(all(len(e["Value"]) == 1024 and e["Version"] >= 1 for e in page["Entries"]),
                  "written workload range has invalid values/versions")
    return summary


def _judge_write_run(ctx, summary):
    """Merge edit 2026-11-03 (ruling D3-16): one run of REQ-F1-SLO-003 passes only if it meets both
    bounds, the throughput of OK PUTs and the PUT p99 (early stopping, with every PUT answered other
    than OK counted as bad); the public runner needs two of three runs for method: statistical."""
    cl = summary["classes"]["PUT"]
    required = ctx.cal["w_min_ops"]
    successful_rate = cl["statuses"].get("OK", 0) / summary["window_s"]
    ctx.note("write_throughput", {"successful_per_second": successful_rate,
                                  "required_per_second": required, "summary": summary})
    ctx.check(successful_rate >= required, f"successful PUT throughput {successful_rate:.1f} < {required}/s")
    if summary["broken_connections"]:
        raise Inconclusive("idload closed-loop latency omits requests on broken connections")
    latency_ok(ctx, summary, "PUT", ctx.cal["p99_W_ms"])


@observation_only
def synchronous_throughput(ctx):
    summary = _write_workload(ctx, "throughput")
    _judge_write_run(ctx, summary)


@observation_only
def synchronous_latency(ctx):
    summary = _write_workload(ctx, "latency")
    _judge_write_run(ctx, summary)
    ctx.note("write_summary", summary)


@observation_only
def snapshot_latency(ctx):
    # Keep the named load phase and full 60+600-second run. A separate fill has
    # the same seed/value pool as the following --no-load-phase invocation.
    fill = tool_run(ctx, "snapshot-fill", "WL-F1-A", fill=True)
    ctx.check(fill["filled_keys"] == 1000000, "snapshot workload load phase was incomplete")
    _loaded_samples(ctx)
    snapshot(ctx, 1000000, "premeasurement_snapshot")
    warmup, window, bound = 60, ctx.cal["window_s"], ctx.cal["p99_snp_ms"]
    args = load_args(ctx, "snapshot-load", "WL-F1-A", rate=ctx.cal["rate_A"], window=window,
                     warmup=warmup, no_load=True, slo=f"PUT={bound}")
    target = server_kw(ctx)
    start = time.monotonic()
    replies = []
    # Merge edit 2026-11-03 (ruling D3-14; REQ-F1-SNP-002 as the task book now
    # states it): a snapshot request every 5000 ms over the whole measurement
    # window, from the end of the warm-up to the end of the window, each one sent
    # 5000 ms after the previous one was answered.
    with ToolProcess(ctx, "snapshot-generator", args) as run:
        next_at = start + warmup
        while True:
            until(ctx, next_at)
            if run.done() or time.monotonic() >= start + warmup + window:
                break
            sent = time.monotonic()
            code, body, _ = ctx.admin("POST", "/snapshot", timeout=120, **target)
            replies.append({"sent_after_launch_s": sent - start,
                            "completed_after_launch_s": time.monotonic() - start,
                            "status": code, "body": body})
            ctx.check(code in (0, 200, 409), f"snapshot under load returned unexpected HTTP status {code}")
            next_at = time.monotonic() + 5
        summary = load_summary(ctx, "snapshot-load", run.result(900))
    ctx.note("snapshot_requests", replies)
    ctx.note("snapshot_load_summary", summary)
    # Merge edit 2026-11-03 (ruling Q17 D3 Q2, non-vacuity, as A's SLO-004): the
    # load phase wrote every key, so every measured GET must be answered OK with a
    # value the workload wrote (idload records any other value as WRONG_RESPONSE)
    # and none may time out; a server that answers wrongly cannot pass.
    gets = summary["classes"].get("GET")
    ctx.check(gets is not None and gets["count"] > 0, "no GET requests were measured")
    wrong = {k: v for k, v in gets["statuses"].items() if k != "OK"}
    ctx.check(not wrong and not gets["timeouts"],
              f"REQ-F1-SEM-001: GETs of loaded keys during snapshots: statuses {gets['statuses']}, "
              f"{gets['timeouts']} timeouts; every one must read the loaded value")
    # A 409 can mean a real automatic snapshot was in progress throughout a
    # request. For a decisive measurement require a completed requested snapshot
    # during the run; no new snapshot-completion latency requirement is inferred.
    if not any(r["status"] == 200 and r["completed_after_launch_s"] < warmup + window for r in replies):
        raise Inconclusive("no requested snapshot was observed completing during the load run")
    latency_ok(ctx, summary, "PUT", bound)
    _loaded_samples(ctx)

