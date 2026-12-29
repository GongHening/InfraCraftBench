# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Compositions of snapshots, retained versions and expiry with recovery."""

import random
import time

from _b_helpers import (admin_stats_at, assert_read, blob, crash, ok, recover,
                      seeded_ledger, server_kw, snapshot, until)

from _b_helpers import observation_only


@observation_only
def snapshot_and_tail(ctx):
    ledger = seeded_ledger(ctx, count=48, value_bytes=32768)
    first_index = snapshot(ctx, ledger.writes, "first_snapshot")
    # Merge edit 2026-11-03 (ladder inheritance): snapshot_index is per member and a
    # rebound test's leader can move across the power loss, so the member that took
    # the snapshot is asked afterwards (on one node: the server, as before).
    snapshot_member = server_kw(ctx).get("node")
    crash(ctx, "drop")
    recover(ctx)
    ledger.verify(scan=True)
    ctx.check(admin_stats_at(ctx, snapshot_member)["snapshot_index"] >= first_index,
              "persisted snapshot_index decreased across restart")
    with ctx.connect() as c:
        for i in range(48):
            key = ledger.key(i)
            ledger.put(c, key, blob(ctx.seed, f"tail-{i}", 8192),
                       expected=ledger.rows[key][1] if ledger.rows[key][0] is not None else 0)
        for i in range(0, 48, 5):
            ledger.delete(c, ledger.key(i))
        # These definite failures must not sneak into recovery state.
        for i in range(1, 48, 5):
            r = c.put(ledger.key(i), b"must-not-appear", expected=0)
            ctx.check(r.status == "VERSION_MISMATCH", "negative condition unexpectedly succeeded")
    second_index = snapshot(ctx, ledger.writes, "second_snapshot")
    ctx.check(second_index >= first_index, "snapshot_index decreased")
    with ctx.connect() as c:
        ledger.put(c, ledger.key(100), blob(ctx.seed, "after-snapshot", 65536))
        ledger.delete(c, ledger.key(2))
    ledger.dump()
    crash(ctx, "torn")
    recover(ctx)
    ledger.verify(scan=True)


@observation_only
def retained_versions(ctx):
    ledger = seeded_ledger(ctx, count=32)
    snapshot(ctx, ledger.writes)
    crash(ctx, "kill")
    recover(ctx)
    ledger.verify()
    with ctx.connect() as c:
        for key, (value, version, _) in list(ledger.rows.items()):
            if value is None:
                # A tombstone's *match* version is zero, even after recovery.
                r = c.put(key, b"wrong-condition", expected=version)
                ctx.check(r.status == "VERSION_MISMATCH", "recovered tombstone matched its stored version")
                ledger.put(c, key, blob(ctx.seed, key.hex(), 1025), expected=0)
            else:
                ledger.delete(c, key, expected=version)
    ledger.dump()
    crash(ctx, "drop")
    recover(ctx)
    ledger.verify(scan=True)


@observation_only
def ttl_original_deadline(ctx):
    rng = random.Random(ctx.seed)
    ttl_ms = 7000 + rng.randrange(0, 1000)
    long_ms = 45000
    short = ctx.key("ttl-short")
    long = ctx.key("ttl-long")
    cleared = ctx.key("ttl-cleared")
    values = {k: blob(ctx.seed, k.hex(), 1024) for k in (short, long, cleared)}
    times, versions = {}, {}
    with ctx.connect() as c:
        for key, ttl in ((short, ttl_ms), (long, long_ms), (cleared, ttl_ms)):
            sent = time.monotonic()
            r = ok(ctx, c.put(key, values[key], ttl_ms=ttl), "TTL PUT")
            times[key] = (sent, time.monotonic(), ttl)
            versions[key] = r["Version"]
        r = ok(ctx, c.put(cleared, values[cleared]), "clear TTL PUT")
        versions[cleared] = r["Version"]
    snapshot(ctx, 4)
    crash(ctx, "drop")
    recover(ctx)
    early_checks = []
    with ctx.connect() as c:
        for key in (short, long):
            r = c.get(key)
            finished = time.monotonic()
            sent, ack, ttl = times[key]
            applicable = finished <= sent + (ttl - 50) / 1000
            if applicable:
                assert_read(ctx, r, values[key], versions[key], key)
            early_checks.append({"key": key.hex(), "within_early_bound": applicable,
                                 "elapsed_from_put_s": finished - sent, "status": r.status})
    # At least one restart occurs before the original short deadline on normal
    # implementations, but slow recovery is not falsely called premature expiry.
    until(ctx, times[short][1] + (ttl_ms + 100) / 1000)
    with ctx.connect() as c:
        ctx.check(c.get(short).status == "NOT_FOUND", "short TTL was reset/forgotten by recovery")
        assert_read(ctx, c.get(cleared), values[cleared], versions[cleared], cleared)
    # Persist an already-expired key, then recover it again.
    snapshot(ctx, 4, "snapshot_after_expiry")
    crash(ctx, "kill")
    recover(ctx)
    with ctx.connect() as c:
        ctx.check(c.get(short).status == "NOT_FOUND", "snapshot resurrected an expired key")
        assert_read(ctx, c.get(cleared), values[cleared], versions[cleared], cleared)
    until(ctx, times[long][1] + (long_ms + 100) / 1000)
    with ctx.connect() as c:
        ctx.check(c.get(long).status == "NOT_FOUND", "long TTL was extended across the second restart")
        assert_read(ctx, c.get(cleared), values[cleared], versions[cleared], cleared)
    ctx.note("ttl", {"short_ttl_ms": ttl_ms, "long_ttl_ms": long_ms, "early_checks": early_checks})


@observation_only
def ttl_elapsed_while_stopped(ctx):
    """Expiry must include downtime, even if no process observes the expiry."""
    key, value = ctx.key("downtime-ttl"), blob(ctx.seed, "downtime", 4096)
    with ctx.connect() as c:
        sent = time.monotonic()
        r = ok(ctx, c.put(key, value, ttl_ms=1500), "TTL PUT")
        ack = time.monotonic()
    # No snapshot here: exercise recovery of expiry directly from durable writes.
    crash(ctx, "drop")
    # Automatic restart is permitted, so this is also valid when recovery began
    # before this wait finishes; it must never extend the original deadline.
    until(ctx, ack + 1.600)
    recover(ctx)
    with ctx.connect() as c:
        ctx.check(c.get(key).status == "NOT_FOUND", "TTL did not elapse across crash/restart")
        # Re-creation must match zero. Version retention is asserted only while
        # safely within its mandatory 60 s window.
        before = time.monotonic()
        new = ok(ctx, c.put(key, b"recreated", expected=0), "recreate expired key")
        # Expiry can precede a delayed ACK. Its earliest possible creation is
        # PUT invocation + TTL, so use that (not ACK + retention) as the bound.
        if time.monotonic() < sent + 1.500 + 60:
            ctx.check(new["Version"] == r["Version"] + 1, "expiry tombstone was lost across restart")
        ctx.note("recreate_elapsed_s", before - ack)

