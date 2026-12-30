# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Snapshots that share memory and disk space with everything else: clients overwrite a nearly full store while one is
written, and the data volume has no room for one."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, wait
import contextlib
from functools import partial
from itertools import cycle
import random
import threading
import time

from native_grader.context import InfraError

from _b2_fault_helpers import service_snapshot, unchanged_services
from _bulk import run_all
from _writer import Writer
from contract import on_node
from crash import post_snapshot, quiet_volume, snapshot_index
from recovery import READY_S, ready, start

MIB = 1 << 20

# ---------------------------------------------------------------- F1-D3-FLT-017
WRITERS = 8
KEYS, VALUE = 3840, 1 << 18         # 94 % of the capacity
EXTRA_RSS = 512 * MIB               # REQ-F1-RES-002, besides the capacity and 16 MiB for each connection
QUICK_S = 1.0                       # a snapshot that took less was over before the clients had written much


def full_store(ctx):
    """REQ-F1-SNP-005: a snapshot of a nearly full store takes no second copy of it into memory, does not stop the
    clients, and replaces no more of the log than it contains. Eight clients overwrite every key once and then the first
    quarter of them again. The snapshot begins after that quarter, so every key changes from then on. The power is cut
    when it has been answered, or after the last write if the answer came at once. The recovery that follows has to
    keep to REQ-F1-RES-002 as well."""
    rng = random.Random(ctx.seed)
    capacity = int(ctx.cal["capacity_bytes"])
    writers = [Writer(ctx, range(n, KEYS, WRITERS), VALUE) for n in range(WRITERS)]
    with contextlib.ExitStack() as connected:
        for writer in writers:
            connected.enter_context(writer)
        ctx.check(all(run_all([writer.write for writer in writers])),
                  "the server closed the connection of a client that was filling the store")
        status, _ = post_snapshot(ctx, "the first snapshot of the full store")
        ctx.check(status == 200, f"POST snapshot of a full store returned {status}")

        def overwrite(writer: Writer, order: list[int]) -> bool:
            return writer.write(order) and writer.write(order[:len(order) // 4])

        orders = [rng.sample(list(writer.versions), len(writer.versions)) for writer in writers]
        stop = threading.Event()
        with ThreadPoolExecutor(max_workers=WRITERS + 1) as pool:
            memory = pool.submit(_highest_rss, ctx, stop)
            try:
                writing = [pool.submit(overwrite, *item) for item in zip(writers, orders)]
                ctx.wait_until(lambda: sum(len(writer.acknowledged) for writer in writers) >= KEYS + KEYS // 4
                               or any(job.done() for job in writing), timeout=60, interval=0.01)
                sent = time.monotonic()
                status, body = post_snapshot(ctx, "the snapshot beside the writers")
                answered = time.monotonic()
                if answered - sent < QUICK_S:
                    wait(writing, timeout=120)
                ended = [job.result() for job in writing if job.done()]
            finally:
                stop.set()
            ctx.note("power_loss", ctx.power_loss(torn=True))
        for job in writing:
            job.result()        # an answer that was wrong
    acknowledged = [at for writer in writers for at in writer.acknowledged if at > sent]
    ctx.note("snapshot_beside_writers", {
        "status": status, "seconds": round(answered - sent, 2), "acknowledged_puts": len(acknowledged),
        "in_flight_at_the_cut": sum(len(writer.in_flight) for writer in writers), "highest_rss_bytes": memory.result()})
    ctx.check(status == 200, f"POST snapshot beside clients that write returned {status}: {body}")
    ctx.check(all(ended), "the server closed the connection of a client while the snapshot was written")
    judge_progress(ctx, sent, answered, acknowledged, finished=len(ended) == WRITERS)
    bound = capacity + EXTRA_RSS + 16 * MIB * WRITERS
    ctx.check(memory.result() <= bound,
              f"the resident set size reached {memory.result()} bytes while a snapshot of the nearly full store was "
              f"written (REQ-F1-RES-002 with {WRITERS} connections: {bound})")
    sizes: list[int] = []
    started = time.monotonic()
    start(ctx, until=lambda: sizes.append(ctx.sut_rss()) or ready(ctx))
    ctx.note("recovery", {"seconds": round(time.monotonic() - started, 1), "highest_rss_bytes": max(sizes)})
    ctx.check(max(sizes) <= capacity + EXTRA_RSS,
              f"the resident set size reached {max(sizes)} bytes while the server recovered the nearly full store "
              f"(REQ-F1-RES-002 without a connection: {capacity + EXTRA_RSS})")
    run_all([partial(writer.verify, "after a power loss that followed the snapshot") for writer in writers])
    with ctx.connect() as c:
        seen, expected = c.stats(), (KEYS, KEYS * (len(Writer.key(0)) + VALUE))
        ctx.check(seen.ok and (seen["LiveKeys"], seen["UsedBytes"]) == expected,
                  f"STATS after the power loss: {seen.fields}; expected LiveKeys and UsedBytes {expected}")


def _highest_rss(ctx, stop: threading.Event) -> int:
    highest = ctx.sut_rss()
    while not stop.wait(0.1):
        highest = max(highest, ctx.sut_rss())
    return highest


def judge_progress(ctx, sent: float, answered: float, acknowledged: list[float], finished: bool) -> None:
    """A server that stops its clients for the snapshot acknowledges nothing in the middle of it. Nothing can be said
    if the snapshot took less than a second, or if the clients had finished before its end."""
    quarter = (answered - sent) / 4
    if quarter < 0.25 or finished:
        return
    ctx.check(any(sent + quarter <= at <= answered - quarter for at in acknowledged),
              f"no PUT was acknowledged in the middle {2 * quarter:.1f} s of a snapshot that took {4 * quarter:.1f} s, "
              "although clients were writing all the time (REQ-F1-SNP-005)")


# ---------------------------------------------------------------- F1-D3-FLT-018
BLOCKS = 640                        # keys with values of 1 MiB
FEW, SMALL = 8, 1 << 16             # keys that are overwritten during an attempt, and the size of their values
LOG = 192 * MIB                     # by how much the log may grow besides the bytes that are written to it
GONE_S = 10.0                       # REQ-F1-SNP-006 and REQ-F1-DUR-003


def no_room(ctx):
    """REQ-F1-SNP-006: a snapshot that the volume has no room for fails, and nothing else does. It leaves no trace on
    the volume and in the numbers, clients can write, the next snapshot succeeds once there is room, and a power loss
    after a failed one takes nothing away. REQ-F1-REC-005: the server recovers from it although the volume is full."""
    before, events = service_snapshot(ctx), len(ctx.lifecycle())
    blocks, few = Writer(ctx, range(BLOCKS), MIB), Writer(ctx, range(BLOCKS, BLOCKS + FEW), SMALL)
    with blocks, few:
        ctx.check(blocks.write() and few.write(),
                  "the server closed the connection of a client that was filling the store")
        for room in (0, BLOCKS * MIB // 2):     # the second round shows that a snapshot succeeds after one that failed
            with_room(ctx, blocks, few)
            without_room(ctx, blocks, few, room)
            ctx.fs("POST", "/fill", {"bytes": 0})
        unchanged_services(ctx, before, events)
        ctx.note("power_loss", ctx.power_loss(torn=True))
    ctx.fs("POST", "/fill", {"bytes": -1})
    ctx.note("restart_on_the_full_volume_s", round(ctx.restart(timeout=READY_S), 1))
    for writer in (blocks, few):
        writer.verify("after a failed snapshot, a power loss and a restart on a full volume")
    with few:
        ctx.check(few.write([BLOCKS], may_be_full=True),
                  "the server closed the connection of a client that was writing to a full volume")
        ctx.fs("POST", "/fill", {"bytes": 0})
        ctx.check(ctx.wait_until(lambda: accepted(few), timeout=GONE_S, interval=0.25),
                  f"REQ-F1-DUR-003: {GONE_S:.0f} s after space was freed, PUTs are still answered NO_SPACE by a server "
                  "that was started on a full volume")


def _taken(ctx) -> tuple[float, int]:
    """The snapshots counter and snapshot_index."""
    return ctx.metrics().get(ctx.metric_name("snapshots_total")) or 0, snapshot_index(ctx.admin_stats())


def with_room(ctx, blocks: Writer, few: Writer) -> None:
    writes, (count, _) = len(blocks.acknowledged) + len(few.acknowledged), _taken(ctx)
    status, body = post_snapshot(ctx, "a snapshot with room")
    ctx.check(status == 200, f"POST snapshot returned {status} although the volume has room for one: {body}")
    judge_persisted(ctx, count, writes)


def judge_persisted(ctx, count: float, writes: int) -> None:
    after, index = _taken(ctx)
    ctx.check(after >= count + 1 and index >= writes,
              f"REQ-F1-SNP-004: a snapshot was answered 200, snapshots_total went from {count} to {after}, and "
              f"snapshot_index is {index}, with {writes} writes acknowledged before the request")


def _occupied(ctx) -> int:
    """The disk blocks of the server's files, as the server sees them: written bytes have blocks before they are
    synced, and the files that are gone do not count."""
    measured = on_node(ctx.server_node(), "du", "-s", "-B1", "/data").split()
    if not measured:
        raise InfraError("du did not run in the container of the node")
    return int(measured[0])


def without_room(ctx, blocks: Writer, few: Writer, room: int) -> None:
    """Ask for a snapshot when this many bytes are free, while a client goes on writing. Bytes that were written to a
    file and never synced take up room on this volume until the next power loss, even if the file has been removed. That
    is no fault of the server, so it gets room for them besides."""
    quiet_volume(ctx)
    occupied, volume = _occupied(ctx), ctx.fs("GET", "/stats")
    filler = volume["quota_bytes"] - volume["usage_bytes"] - volume["dirty_bytes"] - room
    ctx.fs("POST", "/fill", {"bytes": filler})
    before, taken = len(few.acknowledged), []
    stop = threading.Event()
    with ThreadPoolExecutor(max_workers=2) as pool:
        try:
            jobs = [pool.submit(_write_on, few, stop), pool.submit(_watch_volume, ctx, stop)]
            status, body = post_snapshot(ctx, "a snapshot without room", before_each=lambda: taken.append(_taken(ctx)))
        finally:
            stop.set()
        for job in jobs:
            job.result()
    count, index = taken[-1]
    if status == 200:
        ctx.note(f"snapshot_with_{room}_bytes_free", "persisted all the same")
        return judge_persisted(ctx, count, len(blocks.acknowledged) + before)
    ctx.check(500 <= status <= 599, f"REQ-F1-SNP-006: POST snapshot without room for one returned {status}: {body}")
    after = _taken(ctx)
    ctx.check(after == (count, index), f"REQ-F1-SNP-006: a snapshot that failed changed snapshots_total and "
                                       f"snapshot_index from {(count, index)} to {after}")
    allowed = LOG + (len(few.acknowledged) - before) * SMALL
    grown: list[int] = []
    ctx.wait_until(lambda: grown.append(_occupied(ctx) - occupied) or grown[-1] <= allowed,
                   timeout=GONE_S, interval=0.25)
    never_synced = max(0, ctx.fs("GET", "/stats")["dirty_bytes"] - volume["dirty_bytes"])
    ctx.note(f"snapshot_with_{room}_bytes_free", {
        "status": status, "grown_bytes": grown[-1], "allowed_bytes": allowed, "never_synced_bytes": never_synced,
        "refused_puts": few.refused})
    ctx.check(grown[-1] <= allowed, f"REQ-F1-SNP-006: {GONE_S:.0f} s after a snapshot failed, the data files occupy "
                                    f"{grown[-1]} bytes more than before it, and the log explains at most {allowed}")
    # A volume that had no room at all has to be freed before clients can write again.
    ctx.fs("POST", "/fill", {"bytes": filler - never_synced if room else 0})
    ctx.check(ctx.wait_until(lambda: accepted(few), timeout=GONE_S, interval=0.25),
              f"REQ-F1-DUR-003: PUTs are answered NO_SPACE {GONE_S:.0f} s after a failed snapshot has left the volume")


def accepted(writer: Writer) -> bool:
    """Whether a PUT succeeds now."""
    refused = writer.refused
    return writer.write([BLOCKS], may_be_full=True) and writer.refused == refused


def _write_on(writer: Writer, stop: threading.Event) -> None:
    keys = cycle(writer.versions)
    while not stop.wait(0.005):
        if not writer.write([next(keys)], may_be_full=True):
            raise ConnectionError("the server closed the connection of a client during a snapshot")


def _watch_volume(ctx, stop: threading.Event) -> None:
    """The fault volume looks for synced bytes once a second, and whenever it is asked for its numbers. Ask often, so
    that it is full as soon as it should be."""
    while not stop.wait(0.01):
        ctx.fs("GET", "/stats")
