# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Long, contended sessions with conditional operations and final reads."""

import random
import time

from _d4_helpers import (Client, Ledger, availability, finish_history, history_process, initial, pair_events)


def long_sessions(ctx):
    _, members = initial(ctx)
    rng = random.Random(ctx.seed)
    duration = 30
    ledger = Ledger(ctx)
    with Client(ctx) as c:
        ledger.add(c, 24)
        ledger.delete_some(c)
    start = time.monotonic_ns()
    with history_process(ctx, "sessions", duration, clients=64, keys=rng.choice([61, 97, 127]),
                         rate=ctx.cal.get("rate_flt", 1000),
                         mix="get=0.50,put=0.30,cas=0.10,del=0.05,cdel=0.05") as proc:
        events, _ = finish_history(ctx, proc, "sessions", minimum_acks=100,
                                  timeout=duration + 160)
        writes = [(a, b) for a, b in pair_events(events) if a["f"] in ("put", "del")]
        definite = sum(b is not None and b["type"] == "ok" and b.get("value", {}).get("status")
                       in ("OK", "NOT_FOUND", "VERSION_MISMATCH") for a, b in writes)
        ctx.note("definite_session_writes", {"definite": definite, "total": len(writes)})
        ctx.check(definite >= 0.8 * len(writes), "too few session writes completed in the fault-free history")
    availability(ctx, members, "long-session-end", start / 1e9 + 10, check_reads=True)
    ledger.verify()
