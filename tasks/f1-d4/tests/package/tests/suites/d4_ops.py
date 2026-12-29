# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Membership, replacement, snapshot catch-up, and rolling process loss."""

import random
import time

from cbtools.grader.context import Inconclusive
from _d4_helpers import (Client, Ledger, admin_change, availability, finish_history, hold_until,
                      history_process, initial, poll, remove_member, response_ok, seconds,
                      views, wait_catchup, write_json)
from _d4_idload_load import IdloadLoad
from _d4_named_load import NamedLoad, KEYS, VALUE_BYTES
from _d4_sessions import SessionFixture


def _member_workload(ctx, replace=False):
    leader, members = initial(ctx)
    rng = random.Random(ctx.seed)
    spare = rng.choice([n for n in ctx.node_names() if n not in members])
    # Include removing the leader in the non-replacement case, and vary the
    # failed member by role in the replacement case.
    target = rng.choice(members) if replace else leader
    load = IdloadLoad(ctx, leader, "replacement" if replace else "membership")
    load.preload()
    ledger = Ledger(ctx)
    with Client(ctx) as c:
        ledger.add(c, 8)
    fixture = SessionFixture(ctx, "member-session")
    load.start()
    try:
        load.warm()
        if replace:
            ctx.fault("node_down", target, torn=True)
            # A clean majority remains. Removing the down member is serialized
            # before adding the spare, so normal operation returns to three.
            # The removal goes to a leader among the members that are up: just
            # after the fault the others still take a downed leader for the
            # leader (until their election timeout) and would redirect the
            # request to it, where it would wait out its whole budget.
            via = ctx.leader(timeout=30, among=[n for n in members if n != target])
            # Merge edit 2026-10-20 (Q17 rule on preconditions): with a majority running and
            # connected, REQ-F1-REP-005 gives a new leader within elect_ms; none after 30 s is a
            # contract failure, not scaffolding.
            ctx.check(via is not None, "REQ-F1-REP-005: no leader among the remaining members 30 s after "
                                       "one member was powered off")
            remaining, removed_at = remove_member(ctx, target, members, node=via)
            if target == leader:
                # The cluster was without a leader after the fault: the requests the load scheduled
                # meanwhile are still queued in its clients (one request in flight each) when the
                # removal is answered, and requests scheduled after the add would wait behind them.
                # Add the spare, which starts the window, after the 5000 ms REQ-F1-MEM-002 gives the
                # remaining members once a removal is answered.
                hold_until(removed_at + 5)
            request_at = time.monotonic()
            # Merge edit 2026-10-20 (E7 / ruling D4-8): the add is answered within 10000 ms
            # (REQ-F1-MEM-004); the catch-up of MEM-001 (catchup_ms) is waited for separately below.
            code, body, _ = admin_change(ctx, "POST", "/members", {"node": spare},
                                       node=remaining[0], timeout=10)
            ctx.check(code == 200 and spare in body["members"],
                      f"replacement add answered {code}; REQ-F1-MEM-004 requires 200 within 10000 ms "
                      "while a majority is connected and no other change is in progress")
            current = remaining + [spare]
        else:
            request_at = time.monotonic()
            code, body, _ = admin_change(ctx, "POST", "/members", {"node": spare},
                                       node=spare, timeout=10)
            ctx.check(code == 200 and spare in body["members"],
                      f"add answered {code}; REQ-F1-MEM-004 requires 200 within 10000 ms "
                      "while a majority is connected and no other change is in progress")
            current = members + [spare]
        ctx.check(set(body["members"]) == set(current), "add changed unrelated members")
        caught = wait_catchup(ctx, spare, request_at, names=current)
        with Client(ctx, names=current) as c:
            ledger.add(c, 8)
        if not replace:
            target = ctx.leader(timeout=5, among=current)
            if target is None:
                raise Inconclusive("cannot identify the current leader to exercise leader removal")
            current, removed_at = remove_member(ctx, target, current, node=spare)
            availability(ctx, current, "removed-leader", removed_at + 5, puts_only=True, ledger=ledger)
        hold_until(caught + 10)
    finally:
        # End faults before waiting for queued retries and final reads; stop the load even if
        # healing fails, or the load (its child process, for IdloadLoad) outlives the test.
        try:
            healed = ctx.fault("heal_all")
        finally:
            load.finish()
    load.assert_availability(int(request_at * 1e9), int(caught * 1e9))
    availability(ctx, current, "membership-recovered", healed["t_mono_ns"] / 1e9 + 10)
    fixture.replay()
    ledger.verify()
    load.check()


def add_remove(ctx):
    _member_workload(ctx)


def replace_down(ctx):
    _member_workload(ctx, replace=True)


def rolling_restart(ctx):
    _, members = initial(ctx)
    rng = random.Random(ctx.seed)
    order = list(members)
    rng.shuffle(order)
    ctx.note("rolling_order", order)
    fixture = SessionFixture(ctx, "rolling-session")
    ledger = Ledger(ctx)
    with Client(ctx) as c:
        ledger.add(c, 12)
    # 15 s retry budget covers the specified 5 s failover + 1 s response bound.
    # No next outage begins until the previous node is back and has caught up.
    cycles = []
    with history_process(ctx, "rolling", 75, clients=64, keys=100,
                         rate=ctx.cal.get("rate_flt", 1000), mix="get=0.5,put=0.5") as proc:
        try:
            for i, target in enumerate(order):
                if proc.poll() is not None:
                    raise Inconclusive("history ended before all rolling outages were exercised")
                event = ctx.fault("node_down", target)
                remaining = [n for n in members if n != target]
                hold_until(event["t_mono_ns"] / 1e9 + 7)
                ctx.fault("node_up", target)
                healed = ctx.fault("heal_all")
                availability(ctx, members, "rolling-" + str(i), healed["t_mono_ns"] / 1e9 + 10)
                # This is a scheduling precondition for the next fault, not an
                # invented catch-up deadline for a member with retained logs.
                def ready():
                    v = views(ctx, members)
                    leaders = [n for n in members if v[n] and v[n].get("role") == "leader"]
                    return len(leaders) == 1 and v[target] and v[leaders[0]]["applied_index"] - v[target]["applied_index"] <= ctx.cal.get("catchup_gap", 1000)
                if not ctx.wait_until(ready, timeout=30):
                    raise Inconclusive("restarted member has not caught up; cannot safely start next rolling outage")
                fixture.replay(nodes=[target])
                ledger.verify()
                cycles.append((event["t_mono_ns"], time.monotonic_ns()))
            events, summary = finish_history(ctx, proc, "rolling", minimum_acks=100, timeout=300)
            from _d4_helpers import pair_events
            writes = [(a, b) for a, b in pair_events(events) if a["f"] == "put"]
            ctx.check(writes and all(b is not None and b["type"] == "ok" and b.get("value", {}).get("status") == "OK"
                                     for a, b in writes), "rolling restart had a failed session PUT after retries")
            ctx.note("rolling_session_writes", len(writes))
            from _d4_helpers import window_stats
            for start, end in cycles:
                stats = window_stats(events, summary["base_monotonic_ns"], start, end)
                ctx.check(stats["writes"] > 0, "history ended before a rolling restart was exercised")
        finally:
            ctx.fault("heal_all")
    fixture.replay()
    ledger.verify()


def snapshot_catchup_and_space(ctx):
    leader, members = initial(ctx)
    target = random.Random(ctx.seed).choice([n for n in members if n != leader])
    running = [n for n in members if n != target]
    load = NamedLoad(ctx, leader, "snapshot-load")
    load.preload()
    ledger = Ledger(ctx)
    with Client(ctx) as c:
        ledger.add(c, 8)
    fixture = SessionFixture(ctx, "snapshot-session")
    # A known upper bound avoids assuming an atomic disk/STATS snapshot. Every
    # subsequent load PUT overwrites one of the fully preloaded fixed-size keys.
    fixture_sizes = {key: len(value[0]) if value else 0 for key, value in fixture.final.items()}
    for op, fields, _, _, _ in fixture.saved:
        if op == "PUT":
            fixture_sizes[fields["Key"]] = max(fixture_sizes.get(fields["Key"], 0), len(fields["Value"]))
    used_upper = KEYS * (16 + VALUE_BYTES)
    used_upper += sum(len(bytes.fromhex(e["key"])) + len(bytes.fromhex(e["value"])) for e in ledger.entries)
    used_upper += sum(len(key) + size for key, size in fixture_sizes.items())
    load.start()
    samples = []
    exposure = 45
    try:
        load.warm()
        down = ctx.fault("node_down", target)
        began = down["t_mono_ns"] / 1e9
        for step in range(0, exposure + 1, 5):
            hold_until(began + step)
            for node in running:
                # Bracketing STATS are evidence, not an assumed atomic pair
                # with the disk sample. The known data upper bound above is
                # safe even if a member applies commands between observations.
                code, a, _ = ctx.admin("GET", "/stats", node=node)
                ctx.check(code == 200, "running member stats unavailable")
                n = next(n for n in ctx.cluster.nodes if n.name == node)
                fs = ctx.cluster.fs(n, "GET", "/stats")
                code, b, _ = ctx.admin("GET", "/stats", node=node)
                ctx.check(code == 200, "running member stats unavailable")
                # Do not add dirty_bytes: overwrites would be counted twice.
                # Merge edit 2026-10-20 (rulings D3-19/D4-20): the occupied space is the allocated
                # blocks (st_blocks*512, hard links once), which the fault volume reports as
                # `allocated_bytes` in GET /stats; no min() with the logical length.  A fault volume
                # that does not report the field cannot decide this check.
                if not isinstance(fs, dict) or "allocated_bytes" not in fs:
                    raise Inconclusive("the fault volume's /stats has no allocated_bytes field; "
                                       "the occupied-space check cannot be made")
                allocated = fs["allocated_bytes"]
                lower = allocated
                bound = 3 * used_upper + (512 << 20)
                row = {"node": node, "at_ns": time.monotonic_ns(), "usage_bytes": fs["usage_bytes"],
                       "allocated_bytes": allocated,
                       "used_bytes_before": a["used_bytes"], "used_bytes_after": b["used_bytes"],
                       "known_used_upper_bound": used_upper, "bound": bound}
                samples.append(row)
                write_json(ctx, "space-samples.json", samples)
                ctx.check(lower <= bound, "running member retains too much data while peer is down")
        # Ask each remaining member for a persisted snapshot.  409 is permitted;
        # no assertion assumes that a successful snapshot truncates the log.
        for node in running:
            code, _, _ = ctx.admin("POST", "/snapshot", node=node, timeout=30)
            ctx.check(code in (200, 409), "snapshot endpoint failed during catch-up scenario")
        restart = ctx.fault("node_up", target)
        restarted_at = restart["t_mono_ns"] / 1e9
        # Preserve the original four results throughout a possible 300 s
        # catch-up. Refresh only AFTER the down-node space-sampling interval.
        fixture.keepalive()
        # This finite observation checks the intended restart path but cannot
        # prove the SNP-005 missing-log precondition from public interfaces.
        def caught():
            v = views(ctx, members)
            leaders = [n for n in members if v[n] and v[n].get("role") == "leader"]
            return len(leaders) == 1 and v[target] and v[leaders[0]]["applied_index"] - v[target]["applied_index"] <= ctx.cal.get("catchup_gap", 1000)
        catchup_deadline = restarted_at + seconds(ctx, "catchup_ms", 300000)
        def caught_in_time():
            return time.monotonic() <= catchup_deadline and caught() and time.monotonic() <= catchup_deadline
        recovered = ctx.wait_until(caught_in_time, timeout=max(0, catchup_deadline - time.monotonic()))
        ctx.note("restart_catchup", {"observed": recovered, "elapsed_s": time.monotonic() - restarted_at,
                                     "missing_log_precondition": "not externally observable"})
        # Merge edit 2026-10-20 (ruling D4-10, option 1): REQ-F1-SNP-005 is now stated as an
        # observable condition (applied index within catchup_gap of the leader's within catchup_ms of
        # the restart), so missing it is a FAIL.  Whether the snapshot path was used stays unobservable
        # and is not asserted.
        ctx.check(recovered, "REQ-F1-SNP-005: the restarted member's applied index did not come within "
                             f"{ctx.cal.get('catchup_gap', 1000)} of the leader's within "
                             f"{ctx.cal.get('catchup_ms', 300000)} ms of the restart")
    finally:
        try:
            healed = ctx.fault("heal_all")
        finally:
            load.finish()
    availability(ctx, members, "snapshot-recovered", healed["t_mono_ns"] / 1e9 + 10)
    fixture.replay(nodes=[target])
    ledger.verify()
    load.check()
