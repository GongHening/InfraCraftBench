# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Seeded, bounded D4 fault plans. All cleanup is unconditional."""

import random
import time

from cbtools import kvp
from cbtools.grader.context import Inconclusive
from _d4_helpers import (Client, Ledger, admin_change, availability, finish_history, hold_until,
                      history_process, initial, remove_member, seconds, window_stats)
from _d4_record import CutProbes
from _d4_sessions import SessionFixture


def _partition(ctx, minority, majority):
    # Put every spare with the majority. A spare must not bridge an intended cut.
    return ctx.fault("partition", list(minority), [n for n in ctx.node_names() if n not in minority])


def _read_after_thaw(ctx, old_leader, ledger):
    # These PUTs were acknowledged by the majority while this node was frozen.
    # A read invoked after thaw cannot linearize before those acknowledgments.
    # There is no availability assertion during recovery: redirects and
    # indefinite outcomes are allowed, but a definite stale read is not.
    rows = []
    for entry in ledger.entries[-2:]:
        if entry["deleted"]:
            continue
        try:
            with kvp.connect(ctx.schema, ctx.node_addr(old_leader), timeout=0.5) as conn:
                sent = time.monotonic_ns()
                r = conn.get(bytes.fromhex(entry["key"]))
        except OSError:
            continue
        rows.append({"sent_ns": sent, "end_ns": time.monotonic_ns(), "ack_ns": entry["ack_ns"],
                     "status": r.status, "node": old_leader})
        ctx.check(r.status != "NOT_FOUND", "thawed old leader lost a majority-acknowledged write")
        if r.status == "OK":
            ctx.check(r["Value"].hex() == entry["value"] and r["Version"] == entry["version"],
                      "thawed old leader served a stale value/version")
    ctx.note("reads_immediately_after_thaw", rows)


def _run(ctx, plan):
    leader, members = initial(ctx)
    ctx.check(len(members) == 3, "fault plan requires the advertised initial three members")
    rng = random.Random(ctx.seed)
    followers = [n for n in members if n != leader]
    rng.shuffle(followers)
    ledger = Ledger(ctx)
    with Client(ctx) as c:
        ledger.add(c, 12)
        ledger.delete_some(c)
    fixture = SessionFixture(ctx, "fault-session")
    probes = CutProbes(ctx, members)
    clocks = []
    # Keep load running through the fault's grace and recovery intervals.
    duration = 60 if plan in ("flap", "membership_partition") else 43
    recovered_duration = 5
    ctx.note("fault_plan", plan)
    ctx.note("targets", {"leader": leader, "followers": followers})
    with history_process(ctx, "fault", duration, clients=64, keys=100,
                         rate=ctx.cal.get("rate_flt", 1000), mix="get=0.5,put=0.5",
                         extra=["--value-bytes", "1024", "--zipf", "0.99"]) as proc:
        hist_start = time.monotonic_ns()
        hold_until(hist_start / 1e9 + 3 + rng.random() * 2)
        fault_start = time.monotonic_ns()
        fault_log_start = len(ctx.cluster.fault_log)
        try:
            current = ctx.leader(timeout=2, among=members)
            if current is None:
                raise Inconclusive("no leader at fault injection; cannot choose a target by role")
            leader = current
            followers = [n for n in members if n != leader]
            rng.shuffle(followers)
            ctx.note("fault_targets", {"leader": leader, "followers": followers})
            if plan in ("isolate_leader", "minority_follower", "one_way_leader"):
                target = followers[0] if plan == "minority_follower" else leader
                majority = [n for n in members if n != target]
                if plan == "one_way_leader":
                    event = ctx.fault("partition", [target], [n for n in ctx.node_names() if n != target], one_way=True)
                else:
                    event = _partition(ctx, [target], majority)
                probes.start(target, event)
                if target == leader:
                    availability(ctx, majority, "during-cut", event["t_mono_ns"] / 1e9 + seconds(ctx, "elect_ms", 5000),
                                 puts_only=True, ledger=ledger)
                hold_until(event["t_mono_ns"] / 1e9 + 5)
                probes.majority_witness(target, majority)
                hold_until(event["t_mono_ns"] / 1e9 + 12 + rng.random())
            elif plan == "three_singletons":
                event = ctx.fault("partition", *[[n] for n in members], [n for n in ctx.node_names() if n not in members])
                for node in members:
                    probes.start(node, event)
                hold_until(event["t_mono_ns"] / 1e9 + 12)
            elif plan == "bridge":
                left, bridge, right = leader, followers[0], followers[1]
                # one_way explicitly affects only the two named sets in the
                # public backend. Two opposite cuts remove just left<->right.
                ctx.fault("partition", [left], [right], one_way=True)
                event = ctx.fault("partition", [right], [left], one_way=True)
                ctx.note("bridge", {"left": left, "bridge": bridge, "right": right})
                hold_until(event["t_mono_ns"] / 1e9 + 14)
            elif plan == "flap":
                for cycle in range(3):
                    target = [leader, followers[0], followers[1]][cycle]
                    event = _partition(ctx, [target], [n for n in members if n != target])
                    probes.start(target, event)
                    if cycle == 0:
                        availability(ctx, followers, "flap-first", event["t_mono_ns"] / 1e9 + seconds(ctx, "elect_ms", 5000),
                                     puts_only=True, ledger=ledger)
                    hold_until(event["t_mono_ns"] / 1e9 + 5)
                    probes.majority_witness(target, [n for n in members if n != target])
                    hold_until(event["t_mono_ns"] / 1e9 + 7 + rng.random())
                    probes.stop_cuts()
                    ctx.fault("heal_partitions")
                    hold_until(time.monotonic() + 0.2 + rng.random())
            elif plan == "leader_restart":
                event = ctx.fault("node_down", leader, torn=bool(ctx.run_index % 2))
                availability(ctx, followers, "leader-down", event["t_mono_ns"] / 1e9 + seconds(ctx, "elect_ms", 5000),
                             puts_only=True, ledger=ledger)
                hold_until(event["t_mono_ns"] / 1e9 + 12)
                ctx.fault("node_up", leader)
            elif plan == "leader_freeze":
                # Request a window below the 10 s maximum. Reserve command overhead so
                # the verified enclosing interval stays inside the hard limit
                # (merge edit 2026-10-20, ruling D4-19: hold 9.8 s -> 9.5 s; the measured
                # envelope of 9.885 s left only 115 ms of margin).
                before = time.monotonic()
                event = ctx.fault("pause", leader)
                try:
                    availability(ctx, followers, "leader-paused", event["t_mono_ns"] / 1e9 + seconds(ctx, "elect_ms", 5000),
                                 puts_only=True, ledger=ledger)
                    hold_until(before + 9.5)
                finally:
                    ctx.fault("resume", leader)
                    span = time.monotonic() - before
                    ctx.note("freeze_enclosing_seconds", span)
                    if span > 10:
                        raise Inconclusive("pause/resume command overhead exceeded the hard 10 s fault-model limit")
                _read_after_thaw(ctx, leader, ledger)
                hold_until(time.monotonic() + 3)  # include replies after thaw
            elif plan in ("clock_leader_back", "clock_followers_forward"):
                targets = [leader] if plan == "clock_leader_back" else followers
                offset = -180 if plan == "clock_leader_back" else 180
                for node in targets:
                    ctx.fault("clock_offset", node, offset_ms=offset)
                    clocks.append(node)
                hold_until(time.monotonic() + 15)
            elif plan == "clock_partition":
                # Clock steps alone need not expose a stale read lease. Also
                # force a change of majority while the clocks disagree.
                for node, offset in [(leader, -180)] + [(n, 180) for n in followers]:
                    ctx.fault("clock_offset", node, offset_ms=offset)
                    clocks.append(node)
                event = _partition(ctx, [leader], followers)
                probes.start(leader, event)
                # A short ATTEMPT timeout is only a client routing choice, not
                # an availability assertion. Try to create a dependency in the
                # first few hundred ms, while a faulty wall-clock lease might
                # overlap the replacement leader's term.
                probes.majority_witness(leader, followers, attempt_timeout=0.05)
                hold_until(event["t_mono_ns"] / 1e9 + 5)
                probes.majority_witness(leader, followers)
                hold_until(event["t_mono_ns"] / 1e9 + 15)
            elif plan == "loss_delay":
                ctx.fault("set_netem", ctx.node_names(), loss=0.2, delay_ms=100, reorder=0.25, seed=ctx.seed)
                hold_until(time.monotonic() + 18)
            elif plan == "slow_leader_disk":
                ctx.fault("slow_disk", leader, delay_ms=100)
                hold_until(time.monotonic() + 18)
            elif plan == "membership_partition":
                target = followers[0]
                event = _partition(ctx, [target], [n for n in members if n != target])
                probes.start(target, event)
                hold_until(event["t_mono_ns"] / 1e9 + 2)
                # Stop the REP-003 probe before target ceases to be a member.
                probes.stop_cuts()
                members, _ = remove_member(ctx, target, members, node=leader, under_faults=True)
                spare = rng.choice([n for n in ctx.node_names() if n not in members and n != target])
                code, body, _ = admin_change(ctx, "POST", "/members", {"node": spare}, node=leader, timeout=30)
                if code in (0, 503, 504):
                    # Merge edit 2026-10-20 (E7): under faults a 504 is as inconclusive as a 503.
                    raise Inconclusive("partitioned membership change did not complete within observation budget "
                                       f"(answered {code})")
                ctx.check(code == 200 and spare in body["members"], "partitioned add did not commit")
                members.append(spare)
                hold_until(time.monotonic() + 3)
            elif plan == "partition_slow_disk":
                ctx.fault("slow_disk", followers[0], delay_ms=100)
                event = _partition(ctx, [leader], followers)
                probes.start(leader, event)
                # REP-005 is not asserted while the surviving majority has the
                # additional disk fault. Safety still holds for this combination.
                hold_until(event["t_mono_ns"] / 1e9 + 5)
                probes.majority_witness(leader, followers)
                hold_until(event["t_mono_ns"] / 1e9 + 15)
            elif plan == "restart_loss_delay":
                ctx.fault("set_netem", ctx.node_names(), loss=0.2, delay_ms=100, reorder=0.25, seed=ctx.seed)
                ctx.fault("node_down", leader, torn=True)
                hold_until(time.monotonic() + 8)
                ctx.fault("node_up", leader)
                hold_until(time.monotonic() + 7)
            elif plan == "majority_durability":
                lagger, survivor = followers
                event = _partition(ctx, [lagger], [leader, survivor])
                probes.start(lagger, event)
                with Client(ctx, names=[leader, survivor], first=leader) as c:
                    start_index = len(ledger.entries)
                    ledger.add(c, 12)
                    ledger.delete_some(c, start=start_index)
                probes.majority_witness(lagger, [leader, survivor])
                down = ctx.fault("node_down", leader)
                ctx.fault("node_down", survivor, torn=True)
                probes.stop_cuts()
                ctx.fault("heal_partitions")
                up = ctx.fault("node_up", survivor)
                availability(ctx, [survivor, lagger], "durable-majority",
                             max(down["t_mono_ns"] / 1e9 + 5, up["t_mono_ns"] / 1e9 + 10),
                             puts_only=True, ledger=ledger)
                # Verify BEFORE the old leader (possibly the only durable copy
                # in a broken implementation) is brought back.
                ledger.verify(names=[survivor, lagger])
            elif plan == "pause_partition":
                event = _partition(ctx, [followers[0]], [leader, followers[1]])
                probes.start(followers[0], event)
                before = time.monotonic()
                ctx.fault("pause", leader)
                try:
                    hold_until(before + 4)
                finally:
                    ctx.fault("resume", leader)
                    span = time.monotonic() - before
                    ctx.note("combined_pause_seconds", span)
                    if span > 10:
                        raise Inconclusive("combined-plan pause exceeded the hard 10 s limit")
                hold_until(time.monotonic() + 5)
            else:
                raise ValueError("unknown fault plan")
        finally:
            probes.stop_cuts()
            try:
                for node in clocks:
                    ctx.fault("clock_offset", node, offset_ms=0)
            finally:
                try:
                    healed = ctx.fault("heal_all")
                finally:
                    probes.join()
        healed_at = healed["t_mono_ns"] / 1e9
        availability(ctx, members, "recovered", healed_at + 10)
        fixture.replay()
        probes.verify()
        ledger.verify()
        events, summary = finish_history(ctx, proc, "fault", minimum_acks=100,
                                         healthy_windows=[(hist_start, fault_start)], timeout=300)
        effect_at = ctx.cluster.fault_log[fault_log_start]["t_mono_ns"]
        fault_window = window_stats(events, summary["base_monotonic_ns"], effect_at, healed["t_mono_ns"])
        ctx.note("fault_window", fault_window)
        if not fault_window["operations"]:
            raise Inconclusive("history recorded no requests during fault injection")
    # Every plan has a separate post-recovery non-vacuity and safety window.
    with history_process(ctx, "recovered-history", recovered_duration, clients=32, keys=31,
                         rate=ctx.cal.get("rate_flt", 1000), mix="get=0.5,put=0.5") as proc:
        start = time.monotonic_ns()
        finish_history(ctx, proc, "recovered-history", minimum_acks=100,
                       healthy_windows=[(start, start + recovered_duration * 1_000_000_000)], timeout=90)
    ledger.verify()


def isolate_leader(ctx):
    _run(ctx, "isolate_leader")


def minority_follower(ctx):
    _run(ctx, "minority_follower")


def three_singletons(ctx):
    _run(ctx, "three_singletons")


def bridge(ctx):
    _run(ctx, "bridge")


def flap(ctx):
    _run(ctx, "flap")


def leader_restart(ctx):
    _run(ctx, "leader_restart")


def leader_freeze(ctx):
    _run(ctx, "leader_freeze")


def clock_leader_back(ctx):
    _run(ctx, "clock_leader_back")


def clock_followers_forward(ctx):
    _run(ctx, "clock_followers_forward")


def loss_delay(ctx):
    _run(ctx, "loss_delay")


def slow_leader_disk(ctx):
    _run(ctx, "slow_leader_disk")


def membership_partition(ctx):
    _run(ctx, "membership_partition")


def partition_slow_disk(ctx):
    _run(ctx, "partition_slow_disk")


def restart_loss_delay(ctx):
    _run(ctx, "restart_loss_delay")


def majority_durability(ctx):
    _run(ctx, "majority_durability")


def pause_partition(ctx):
    _run(ctx, "pause_partition")


def one_way_leader(ctx):
    _run(ctx, "one_way_leader")


def clock_partition(ctx):
    _run(ctx, "clock_partition")
