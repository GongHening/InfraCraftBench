# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""A single history spanning three independent crashes, including torn power loss."""

import json
import random
import time
from pathlib import Path

from native_grader.context import Inconclusive

from _b_helpers import (ToolProcess, blob, check_history_file, crash, recover, save,
                      seeded_ledger, until)

from _b_helpers import observation_only
from _d4_helpers import check_session_errors


def audit_history(events, key_count):
    """Check coverage without treating ambiguous writes as failed writes."""
    writes = sum(e["type"] == "ok" and e["f"] in ("put", "del")
                 and e.get("value", {}).get("status") == "OK" for e in events)
    completions = [e for e in events if e["type"] in ("ok", "fail", "info")]
    tail = completions[-key_count:]
    final_complete = (len(tail) == key_count and len({e["key"] for e in tail}) == key_count
                      and all(e["f"] == "get" and e["type"] == "ok"
                              and e.get("value", {}).get("status") in ("OK", "NOT_FOUND") for e in tail))
    return {"acknowledged_writes": writes, "events": len(events),
            "final_read_keys": len({e["key"] for e in tail}), "final_complete": final_complete}


@observation_only
def repeated_crashes(ctx):
    # Explicit reduced fault-test load: 240 ops/s, 8 connections, pipeline 2,
    # 128 contended keys, 1 KiB values. This keeps exhaustive checking tractable.
    sentinel = seeded_ledger(ctx, count=12)
    name, keys = "repeated-crashes", 128
    duration = ctx.cal.get("fast_crash_history_s", 90)
    if getattr(ctx, "rebind", None):
        # A whole-cluster crash can move the leader. Use session clients that follow NOT_LEADER
        # across all nodes and record the 16-client load for the kv-session model. The fixed
        # address used by idload history cannot follow a leader change.
        args = ["idload", "cluster-history", "--kvp", ctx.kvp_json(),
                "--endpoints", ctx.endpoints_file(all_nodes=True), "--duration", f"{duration}s",
                "--clients", "16", "--keys", str(keys), "--rate", "240", "--value-bytes", "1024",
                "--seed", str(ctx.seed), "--key-prefix", ctx.key("history/").decode(),
                "--mix", "get=0.4,put=0.3,cas=0.15,del=0.1,cdel=0.05", "--final-read",
                "--out", str(Path(ctx.out) / f"{name}.jsonl")]
        model = "kv-session"
    else:
        args = ["idload", "history", "--kvp", ctx.kvp_json(), "--endpoints", ctx.endpoints_file(),
                "--duration", f"{duration}s", "--connections", "8", "--depth", "2", "--keys", str(keys),
                "--rate", "240", "--value-bytes", "1024", "--seed", str(ctx.seed),
                "--key-prefix", ctx.key("history/").decode(), "--op-timeout", "2s", "--final-read",
                "--out", str(Path(ctx.out) / f"{name}.jsonl")]
        model = "kv-versioned"
    started = time.monotonic()
    rng = random.Random(ctx.seed)
    fault_records = []
    with ToolProcess(ctx, "history-generator", args) as job:
        for i, mode in enumerate(("kill", "drop", "torn")):
            until(ctx, time.monotonic() + (8 if i == 0 else 5) + rng.uniform(0, 1))
            if job.done():
                result = job.result()
                raise Inconclusive(f"history ended before all planned faults: {result.stderr[-300:]}")
            fault_records.append({"mode": mode, "seconds_after_launch": time.monotonic() - started})
            crash(ctx, mode)
            recover(ctx)
            sentinel.verify()
            with ctx.connect() as c:
                sentinel.put(c, sentinel.key(100 + i), blob(ctx.seed, f"after-fault-{i}", 4096))
        result = job.result(240)
    (Path(ctx.out) / f"{name}.stderr").write_text(result.stderr)
    if result.returncode != 0:
        raise Inconclusive(f"history generator could not complete: {result.stderr[-500:]}")
    summary = json.loads(result.stdout)
    save(ctx, f"{name}.summary.json", summary)
    if model == "kv-session":
        check_session_errors(ctx, summary)
    events = [json.loads(line) for line in (Path(ctx.out) / f"{name}.jsonl").read_text().splitlines()]
    coverage = audit_history(events, keys)
    ctx.note("history_coverage", coverage)
    ctx.note("fault_offsets", fault_records)
    ctx.check(coverage["acknowledged_writes"] >= 100, "history has too few acknowledged writes to be a durability witness")
    if not coverage["final_complete"]:
        raise Inconclusive("history's final read phase did not obtain a definite read of every key")
    check_history_file(ctx, name, model=model)
    sentinel.verify(scan=True)

