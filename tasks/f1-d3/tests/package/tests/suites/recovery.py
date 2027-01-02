# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Recoveries that are interrupted, and faults that follow right after one that was not."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
import random
import time

from native_grader.context import Inconclusive

from _b_helpers import seeded_ledger, sigterm_stop
from _writer import Writer
from crash import checkpoint, confirm_cut, post_snapshot, quiet_volume

READY_S = 90.0                      # interfaces/deploy.md Section 8
BLOCKS, BLOCK = 96, 1 << 20         # keys and the size of their values: enough for a recovery that takes a moment
# Preferred checkpoints. An implementation may use neither operation during recovery.
CUTS = [("fsync", 1, "before"), ("rename", 1, "after"), ("fsync", 1, "after"), ("fsync", 2, "before"),
        ("rename", 1, "before")]
BURST, SMALL = 64, 1 << 14          # keys that are written right before a server with sync=batch stops, and their size


def interrupted(ctx):
    """REQ-F1-REC-005: a recovery that is cut short leaves everything for the next one, and what clients can read after
    a restart is on disk."""
    rng = random.Random(ctx.seed)
    ctx.note("with_always", cut_recoveries(ctx, rng))
    ctx.redeploy(sync="batch")
    ctx.note("with_batch", cut_after_restart(ctx))


def cut_during_recovery(ctx, op, nth, when):
    """Try the requested publication point, then an earlier call or a data read during recovery.
    A recovery from a warm cache may finish without issuing any matching volume request."""
    attempts = []
    target, number = op, nth
    alternatives = [name for name in ("read", "fsync", "rename", "write") if name != op]
    for _ in range(6):
        ctx.fs("POST", "/arm", {"op": target, "nth": number, "path_substr": "", "when": when})
        started = time.monotonic_ns()
        try:
            start(ctx, until=lambda: ctx.fs("GET", "/stats")["armed_hit"] or ready(ctx))
            already_ready = ready(ctx)
            point = checkpoint(ctx.fs("GET", "/stats"), started, not already_ready)
            point.update(op=target, nth=number, ready_before_cut=already_ready, cut_ns=time.monotonic_ns())
        finally:
            loss = ctx.power_loss(torn=True)
        confirm_cut(point, loss)
        attempts.append({**point, **loss})
        if point["outcome"] == "held" or (not alternatives and point["outcome"] == "no_matching_call"):
            return {"armed": f"{when} {op} #{nth}", "armed_hit": attempts[0]["armed_hit"],
                    "interrupted": point["outcome"] == "held", "attempts": attempts}
        if point["outcome"] == "fewer_calls":
            number = 1
        elif alternatives:
            target, number = alternatives.pop(0), 1
    raise Inconclusive(f"the volume checkpoint {when} {op} #{nth} kept falling outside recovery")


def cut_recoveries(ctx, rng: random.Random) -> list[dict]:
    """Every round begins with a power loss that tears a write in flight. The recovery from it is cut by another power
    loss at a chosen point, and the next one by a SIGKILL at a random moment. The third one has to find everything.
    After the last round a SIGKILL leaves a write that is complete in its file, but not on disk. A server that finds it
    may keep it or drop it, and once clients can read it, a power loss must not take it back."""
    ledger = seeded_ledger(ctx)
    blocks = Writer(ctx, range(BLOCKS), BLOCK)
    with blocks:
        ctx.check(blocks.write(), "the server closed the connection of a client that was filling the store")
    status, _ = post_snapshot(ctx, "the snapshot before the first recovery")
    ctx.check(status == 200, f"POST snapshot returned {status}")
    cuts = []
    for op, nth, when in CUTS:
        with blocks:
            ctx.check(blocks.write(rng.sample(range(BLOCKS), 8)), "the server closed a connection after its recovery")
            preparation = stop_in_a_write(ctx, blocks, rng.randrange(BLOCKS), lambda: ctx.power_loss(torn=True))
        cut = cut_during_recovery(ctx, op, nth, when)
        cut["initial_write"] = preparation
        cuts.append(cut)
        start(ctx, until=lambda: any(service["state"] == "running" for _, service in ctx.services()))
        time.sleep(rng.uniform(0.02, 0.3))
        cut["ready_before_kill"] = ready(ctx)
        ctx.kill_all()
        ctx.restart(timeout=READY_S)
        actual = cut["attempts"][-1]
        after = (f"after a recovery that was cut {when} its {actual['op']} #{actual['nth']}, and one that was killed"
                 if cut["interrupted"] else "after a recovery with no matching volume operation and one that was killed")
        blocks.verify(after)
        ledger.verify(scan=True)
        judge_stats(ctx, blocks, ledger, after)
    with blocks:
        last = stop_in_a_write(ctx, blocks, rng.randrange(BLOCKS), lambda: kill_in_the_fsync(ctx))
    start(ctx, until=lambda: ready(ctx))
    after = "after a SIGKILL"
    if last["outcome"] == "held":
        after += " that came before the fsync of the last write"
    blocks.verify(after)
    cuts.append({"stopped_by": after.removeprefix("after a "), "last_write": last, **ctx.power_loss()})
    ctx.restart(timeout=READY_S)
    blocks.verify(f"{after}, a recovery, and a power loss")
    ledger.verify()
    return cuts


def stop_in_a_write(ctx, blocks: Writer, key: int, stop) -> dict:
    """Record whether a write was still in flight and its fsync held when the server stopped."""
    quiet_volume(ctx)
    ctx.fs("POST", "/arm", {"op": "fsync", "nth": 1, "path_substr": "", "when": "before"})
    with ThreadPoolExecutor(max_workers=1) as pool:
        started = time.monotonic_ns()
        last = pool.submit(blocks.write, [key])
        try:
            ctx.wait_until(lambda: ctx.fs("GET", "/stats")["armed_hit"] or last.done(), timeout=5, interval=0.005)
            point = checkpoint(ctx.fs("GET", "/stats"), started, not last.done())
            point.update(op="fsync", when="before", cut_ns=time.monotonic_ns())
        finally:
            loss = stop()
        point["acknowledged"] = last.result()
        if loss is not None:
            confirm_cut(point, loss)
            point.update(loss)
        return point


def kill_in_the_fsync(ctx) -> None:
    """SIGKILL every server process, and let go of the fsync only then: it fails without having synced anything, and the
    data stay in the page cache. A process cannot end before its fsync does."""
    for node, service in ctx.services():
        if service["state"] == "running":
            with suppress(RuntimeError):            # it has ended on its own meanwhile; kill_all makes sure of that
                ctx.cluster.signal(service["name"], "KILL", node=node, group=True)
    ctx.fs("POST", "/arm", {"op": "none", "nth": 1, "path_substr": "", "when": "before"})
    ctx.kill_all()


def cut_after_restart(ctx) -> list[dict]:
    """With config.sync = batch, a SIGKILL leaves acknowledged writes that were never synced. The server that starts
    next finds them, and has to make them durable before it is ready. A server that stops on SIGTERM has to do so
    within 1000 ms of the last acknowledgment (REQ-F1-DUR-006)."""
    keys, cuts = Writer(ctx, range(BURST), SMALL), []
    for signal in ("KILL", "KILL", "KILL", "TERM"):
        with keys:
            ctx.check(keys.write(), "the server closed the connection of a client that was writing")
            if signal == "KILL":
                ctx.kill_all()
                start(ctx, until=lambda: ready(ctx))
            else:
                sigterm_stop(ctx)
                time.sleep(max(0.0, keys.acknowledged[-1] + 1.0 - time.monotonic()))
            cuts.append({"stopped_by": f"SIG{signal}", **ctx.power_loss()})
        ctx.restart(timeout=READY_S)
        keys.verify(f"with config.sync = batch, after SIG{signal} and a later power loss")
    return cuts


def start(ctx, until) -> None:
    ctx.restart(wait_ready=False)
    ctx.check(ctx.wait_until(until, timeout=READY_S, interval=0.01),
              f"REQ-F1-REC-005: the server did not become ready within {READY_S:.0f} s of its start")


def ready(ctx) -> bool:
    return ctx.http("admin", "/readyz", timeout=0.5)[0] == 200


def judge_stats(ctx, blocks: Writer, ledger, when: str) -> None:
    """Records that a recovery has applied twice show in the numbers first."""
    live = [len(key) + len(value) for key, (value, _, _) in ledger.rows.items() if value is not None]
    deleted = sum(len(key) for key, (value, _, _) in ledger.rows.items() if value is None)
    count, used = len(live) + BLOCKS, sum(live) + BLOCKS * (len(blocks.key(0)) + BLOCK)
    with ctx.connect() as c:
        seen = c.stats()
    # The keys that were deleted may have been reclaimed after 60 s.
    ctx.check(seen.ok and seen["LiveKeys"] == count and used <= seen["UsedBytes"] <= used + deleted,
              f"{when}, STATS answered {seen.fields}; expected LiveKeys {count} and UsedBytes {used + deleted}")
