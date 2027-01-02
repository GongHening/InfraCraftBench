# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""What clients can still do while the disk does not answer."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, suppress
from functools import partial
import random
import struct
import time

from _bulk import IN_FLIGHT, RESPONSE_S, Shape, batches, run_all
from crash import checkpoint, confirm_cut, quiet_volume
from native_grader.context import Inconclusive

KEYS, VALUE = 1000, 1024            # keys that nobody writes while the fsync is held, and the size of their values
READERS = 4                         # connections that read them; one more is opened while the fsync is held
WRITERS, WRITTEN = 32, 64           # connections with 128 PUTs of other keys in flight each, and the size of the values
HELD_S = 60.0                       # longer than any fsync is held


def reads_go_on(ctx):
    """REQ-F1-DUR-008: one fsync is held, and 4096 PUTs wait for it. Clients that read other keys get their responses
    all the same, on connections that were open before and on a new one. Then the power is cut, so that a server which
    has answered the PUTs without waiting is found out as well (REQ-F1-DUR-001)."""
    attempts = []
    ctx.note("fsync_attempts", attempts)
    for retry in (False, True):
        if retry:
            ctx.redeploy()
        point = _observe_reads(ctx)
        attempts.append(point)
        if point["outcome"] in ("held", "durable_without_fsync"):
            return
    raise Inconclusive("no overlap between the stalled fsync, pending writes and independent reads")


def _observe_reads(ctx):
    noise = random.Random(ctx.seed).randbytes(VALUE + KEYS)
    stored = {b"r%015d" % i: struct.pack(">I", i) + noise[i:i + VALUE - 4] for i in range(KEYS)}
    with ctx.connect(timeout=30) as c:
        for some in batches(list(stored)):
            for r in c.pipeline([("PUT", {"Key": key, "Value": stored[key]}, ()) for key in some]):
                ctx.check(r.ok, f"a PUT before the fsync is held was answered {r.status}")
        for key in list(stored)[::8]:
            ctx.check(c.delete(key).ok, "a DELETE before the fsync is held was not answered OK")
            stored[key] = None
    lanes = batches([b"w%015d" % i for i in range(WRITERS * IN_FLIGHT)])
    puts = Shape(ctx.schema, "PUT", len(lanes[0][0]), noise[:WRITTEN])
    with ExitStack() as connected, ThreadPoolExecutor(max_workers=WRITERS) as pool:
        writers = [connected.enter_context(ctx.connect(timeout=RESPONSE_S)) for _ in lanes]
        readers = [connected.enter_context(ctx.connect(timeout=RESPONSE_S)) for _ in range(READERS)]
        quiet_volume(ctx)
        ctx.fs("POST", "/arm", {"op": "fsync", "nth": 1, "path_substr": "", "when": "before"})
        try:
            # A fast first lane can finish before another lane issues its
            # fsync. Observe all the sends before deciding there is no call.
            attempts = [{} for _ in lanes]
            writing = [pool.submit(put_in_vain, ctx, c, puts.batch(keys), attempt)
                       for c, keys, attempt in zip(writers, lanes, attempts)]
            ctx.wait_until(lambda: all("sent_ns" in a or job.done() for a, job in zip(attempts, writing))
                           and (ctx.fs("GET", "/stats")["armed_hit"] or all(job.done() for job in writing)),
                           timeout=RESPONSE_S, interval=0.01)
            time.sleep(0.2)
            state = ctx.fs("GET", "/stats")
            sent = sum(len(keys) for keys, a in zip(lanes, attempts) if "sent_ns" in a)
            pending = sum(len(keys) - a.get("replies", 0) for keys, a, job in zip(lanes, attempts, writing)
                          if "sent_ns" in a and not job.done())
            first_send = min((a["start_ns"] for a in attempts if "sent_ns" in a), default=time.monotonic_ns())
            point = checkpoint(state, first_send, pending > 0)
            point.update(sent=sent, pending=pending, reads_start_ns=time.monotonic_ns())
            began = time.monotonic()
            try:
                run_all([partial(read_as_a_new_client, ctx, stored),
                         *(partial(read_all, ctx, c, stored) for c in readers)])
            except TimeoutError as error:
                ctx.fail("REQ-F1-DUR-008: while an fsync was held, a HELLO or a read that has nothing to do with the "
                         f"writes waiting for it was not answered within {RESPONSE_S * 1000:.0f} ms: {error}")
            point.update(seconds=round(time.monotonic() - began, 3), reads_end_ns=time.monotonic_ns())
            end = ctx.fs("GET", "/stats")
            if (sent != WRITERS * IN_FLIGHT or state["armed_hit"] != end["armed_hit"]
                    or state["armed_at_ns"] != end["armed_at_ns"]):
                point["outcome"] = "outside_window"
            point["fsync_held"] = point["outcome"] == "held"
            ctx.note("reads_beside_the_held_fsync", point)
        finally:
            loss = ctx.power_loss()
            ctx.note("power_loss", loss)
        confirm_cut(point, loss)
        acknowledged = [job.result() for job in writing]
    successful = sum(map(len, acknowledged))
    ctx.note("puts_answered_before_the_cut", successful)
    ctx.restart(timeout=90)
    with ctx.connect(timeout=30) as c:
        read_all(ctx, c, stored)
        for keys, answered in zip(lanes, acknowledged):
            for i, r in enumerate(c.pipeline([("GET", {"Key": key}, ()) for key in keys]), start=1):
                ctx.check(r.ok or (i not in answered and r.status == "NOT_FOUND"),
                          f"after the power loss, GET of a key returned {r.status}; while the fsync was held, its PUT "
                          f"was {'' if i in answered else 'not '}answered OK")
                ctx.check(not r.ok or (r["Version"], r["Value"]) == (1, noise[:WRITTEN]),
                          "after the power loss, a key does not hold what its only PUT has stored")
    if point["outcome"] == "no_matching_call" and successful and sum(a.get("replies", 0) for a in attempts) == sent:
        # O_SYNC and O_DSYNC need no fsync. Require the acknowledged
        # writes to survive the cut before classifying that case.
        point["outcome"] = "durable_without_fsync"
    return point


def put_in_vain(ctx, c, requests: list[bytes], attempt) -> set[int]:
    """Send PUTs and take the responses that arrive before the connection ends. Returns the RequestIds of those that
    were answered OK."""
    answered, missing = set(), set(range(1, len(requests) + 1))
    with suppress(OSError):
        data = b"".join(requests)
        attempt["start_ns"] = time.monotonic_ns()
        c.send(data)
        attempt["sent_ns"] = time.monotonic_ns()
        while missing:
            r = c.recv_response(timeout=HELD_S)
            ctx.check(r.request_id in missing, f"unexpected PUT RequestId {r.request_id}")
            missing.remove(r.request_id)
            attempt["replies"] = len(requests) - len(missing)
            if r.ok:
                answered.add(r.request_id)
    return answered


def read_as_a_new_client(ctx, stored: dict[bytes, bytes | None]) -> None:
    with ctx.raw(timeout=RESPONSE_S) as c:
        deadline = time.monotonic() + RESPONSE_S
        hello = c.hello()
        if time.monotonic() > deadline:
            raise TimeoutError("late HELLO response")
        ctx.check(hello.ok, f"REQ-F1-DUR-008: HELLO was answered {hello.status} while an fsync was held")
        read_all(ctx, c, stored)


def read_all(ctx, c, stored: dict[bytes, bytes | None]) -> None:
    """GET every key (None: it was deleted), and SCAN the range that holds all of them."""
    for some in batches(list(stored)):
        # One send for the entire pipeline. The last response has the same
        # deadline as the first, whichever RequestId arrives first.
        pending = {c.alloc_id(): key for key in some}
        data = b"".join(c.schema.request("GET", rid, {"Key": key}) for rid, key in pending.items())
        deadline = time.monotonic() + RESPONSE_S
        c.send(data)
        replies = []
        while pending:
            r = c.recv_response(timeout=max(0.0, deadline - time.monotonic()))
            if time.monotonic() > deadline:
                raise TimeoutError(f"late GET response for RequestId {r.request_id}")
            ctx.check(r.request_id in pending, f"unexpected GET RequestId {r.request_id}")
            replies.append((pending.pop(r.request_id), r))
        for key, r in replies:
            expected = ("NOT_FOUND", None, None) if stored[key] is None else ("OK", 1, stored[key])
            ctx.check((r.status, r.fields.get("Version"), r.fields.get("Value")) == expected,
                      f"GET of {key!r}, which nobody writes, returned {r.status}; expected {expected[0]} and the value "
                      "that was stored")
    entries, cursor = [], b""
    while cursor is not None and len(entries) <= KEYS:
        deadline = time.monotonic() + RESPONSE_S
        page = c.scan(b"r", b"s", KEYS, cursor)
        if time.monotonic() > deadline:
            raise TimeoutError("late SCAN response")
        ctx.check(page.ok, f"SCAN of keys that nobody writes returned {page.status}")
        entries += page["Entries"]
        cursor = page["NextCursor"] if page["Entries"] and page["NextCursor"] else None
    ctx.check([(e["Key"], e["Version"], e["Value"]) for e in entries]
              == [(key, 1, value) for key, value in stored.items() if value is not None],
              f"SCAN of keys that nobody writes returned {len(entries)} entries that are not the live keys with their "
              "versions and values")
