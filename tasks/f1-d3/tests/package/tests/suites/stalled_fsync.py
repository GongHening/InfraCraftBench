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
from crash import quiet_volume

KEYS, VALUE = 1000, 1024            # keys that nobody writes while the fsync is held, and the size of their values
READERS = 4                         # connections that read them; one more is opened while the fsync is held
WRITERS, WRITTEN = 32, 64           # connections with 128 PUTs of other keys in flight each, and the size of the values
HELD_S = 60.0                       # longer than any fsync is held


def reads_go_on(ctx):
    """REQ-F1-DUR-008: one fsync is held, and 4096 PUTs wait for it. Clients that read other keys get their responses
    all the same, on connections that were open before and on a new one. Then the power is cut, so that a server which
    has answered the PUTs without waiting is found out as well (REQ-F1-DUR-001)."""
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
            writing = [pool.submit(put_in_vain, writers[0], puts.batch(lanes[0]))]
            # A server whose writes are durable without an fsync answers them, and there is nothing to hold.
            ctx.wait_until(lambda: ctx.fs("GET", "/stats")["armed_hit"] or writing[0].done(), timeout=2, interval=0.01)
            writing += [pool.submit(put_in_vain, c, puts.batch(keys)) for c, keys in zip(writers[1:], lanes[1:])]
            time.sleep(0.2)     # for the server to get them
            began = time.monotonic()
            try:
                run_all([partial(read_as_a_new_client, ctx, stored),
                         *(partial(read_all, ctx, c, stored) for c in readers)])
            except TimeoutError as error:
                ctx.fail("REQ-F1-DUR-008: while an fsync was held, a HELLO or a read that has nothing to do with the "
                         f"writes waiting for it was not answered within {RESPONSE_S * 1000:.0f} ms: {error}")
            ctx.note("reads_beside_the_held_fsync", {"seconds": round(time.monotonic() - began, 3),
                                                     "fsync_held": ctx.fs("GET", "/stats")["armed_hit"]})
        finally:
            ctx.note("power_loss", ctx.power_loss())
        acknowledged = [job.result() for job in writing]
    ctx.note("puts_answered_before_the_cut", sum(map(len, acknowledged)))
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


def put_in_vain(c, requests: list[bytes]) -> set[int]:
    """Send PUTs and take the responses that arrive before the connection ends. Returns the RequestIds of those that
    were answered OK."""
    answered, missing = set(), len(requests)
    with suppress(OSError):
        c.send(b"".join(requests))
        while missing:
            r = c.recv_response(timeout=HELD_S)
            missing -= 1
            if r.ok:
                answered.add(r.request_id)
    return answered


def read_as_a_new_client(ctx, stored: dict[bytes, bytes | None]) -> None:
    with ctx.raw(timeout=RESPONSE_S) as c:
        hello = c.hello()
        ctx.check(hello.ok, f"REQ-F1-DUR-008: HELLO was answered {hello.status} while an fsync was held")
        read_all(ctx, c, stored)


def read_all(ctx, c, stored: dict[bytes, bytes | None]) -> None:
    """GET every key (None: it was deleted), and SCAN the range that holds all of them."""
    for some in batches(list(stored)):
        for key, r in zip(some, c.pipeline([("GET", {"Key": key}, ()) for key in some])):
            expected = ("NOT_FOUND", None, None) if stored[key] is None else ("OK", 1, stored[key])
            ctx.check((r.status, r.fields.get("Version"), r.fields.get("Value")) == expected,
                      f"GET of {key!r}, which nobody writes, returned {r.status}; expected {expected[0]} and the value "
                      "that was stored")
    entries, cursor = [], b""
    while cursor is not None and len(entries) <= KEYS:
        page = c.scan(b"r", b"s", KEYS, cursor)
        ctx.check(page.ok, f"SCAN of keys that nobody writes returned {page.status}")
        entries += page["Entries"]
        cursor = page["NextCursor"] if page["Entries"] and page["NextCursor"] else None
    ctx.check([(e["Key"], e["Version"], e["Value"]) for e in entries]
              == [(key, 1, value) for key, value in stored.items() if value is not None],
              f"SCAN of keys that nobody writes returned {len(entries)} entries that are not the live keys with their "
              "versions and values")
