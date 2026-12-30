# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""What the store holds decides how much memory and disk space it takes and what still fits: not how often keys are
written, not how many clients write at the same moment, and not how often the server is killed."""

from __future__ import annotations

from collections import Counter
from functools import partial
import random
import struct
import threading
import time

from native_grader.context import Inconclusive

from _b2_fault_helpers import service_snapshot, unchanged_services
from _b2_wire import Wire, version
from _bulk import IN_FLIGHT, RETRY_S, Channel, Shape, run_all

MIB = 1 << 20
KEY_BYTES = 16
CHANNELS = 8

# ---------------------------------------------------------------- F1-D3-FLT-015
RENEWED = 125                       # keys of each connection
ROUNDS, CYCLES = 20, 150            # a cycle renews every key twice and then deletes it
HOUR_MS = 3_600_000
GROWTH = 64 * MIB                   # REQ-F1-RES-004
SPACE, SPACE_S = 256 * MIB, 30.0    # REQ-F1-SNP-007: besides three times the used bytes, and after the last write
KILLS = 6
LARGE_KEYS, LARGE = 16, 1 << 16     # keys that are overwritten between the kills, and the size of their values, ...
PASSES = 60                         # ... which makes 60 MiB for each server process


def renewals(ctx):
    """REQ-F1-RES-004 and REQ-F1-SNP-007: what a write leaves behind in memory and on the data volume goes when later
    writes of the key replace it. 1000 keys are renewed and deleted 9000 times in all, always with a TTL that ends long
    after the check. Then a few keys are overwritten while the server is killed again and again, each time long before
    one process has written as much as the data volume may hold."""
    ctx.redeploy(capacity_bytes=64 * MIB, sync="batch")
    before, events = service_snapshot(ctx), len(ctx.lifecycle())
    value = b"\x5a" * 64
    renew = Shape(ctx.schema, "PUT", KEY_BYTES, value, ttl=True)
    delete = Shape(ctx.schema, "DELETE", KEY_BYTES)
    lanes = [[b"r%d%014d" % (n, i) for i in range(RENEWED)] for n in range(CHANNELS)]
    cycles = []
    for keys in lanes:
        puts = [request + struct.pack(">Q", HOUR_MS) for request in renew.batch(keys)]
        deletes = delete.batch(keys)
        cycles.append(((puts, b"".join(puts)), (puts, b"".join(puts)), (deletes, b"".join(deletes))))
    rss = []
    channels = [Channel(ctx) for _ in lanes]
    try:
        for _ in range(ROUNDS):
            run_all([partial(_renew, *item) for item in zip(channels, cycles)])
            rss.append(ctx.sut_rss())
    finally:
        for channel in channels:
            channel.close()
    ctx.note("rss_bytes", rss)
    judge_growth(ctx, rss)
    with Wire(ctx) as control:
        for key in sum(lanes, []):
            version(ctx, control.put(key, value, expected=0), 3 * CYCLES * ROUNDS + 1)
        live = RENEWED * CHANNELS
        used = live * (KEY_BYTES + len(value))
        judge_stats(ctx, control, live, used, "the renewals")
    judge_space(ctx, used, "after the renewals")
    unchanged_services(ctx, before, events)
    kills(ctx, live, used)


def kills(ctx, live: int, used: int) -> None:
    """Overwrite a few large values, kill the server, and again. The server starts with the log that the processes
    before it have left, and has to get rid of it although no process writes much."""
    keys = [b"l%015d" % i for i in range(LARGE_KEYS)]
    requests = Shape(ctx.schema, "PUT", KEY_BYTES, random.Random(ctx.seed).randbytes(LARGE)).batch(keys)
    data = b"".join(requests)
    for _ in range(KILLS):
        with Channel(ctx) as channel:
            for _ in range(PASSES):
                channel.write_all(requests, data)
        ctx.kill_all()
        ctx.restart(timeout=90)
    live, used = live + LARGE_KEYS, used + LARGE_KEYS * (KEY_BYTES + LARGE)
    judge_space(ctx, used, f"after {KILLS} times {LARGE_KEYS * PASSES * LARGE / MIB:.0f} MiB of PUTs and a SIGKILL")
    with Wire(ctx) as control:
        for key in keys:
            version(ctx, control.get(key), KILLS * PASSES)
        judge_stats(ctx, control, live, used, "the kills")


def judge_space(ctx, used: int, when: str) -> None:
    bound, seen = 3 * used + SPACE, []
    ctx.wait_until(lambda: seen.append(ctx.fs("GET", "/stats")["allocated_bytes"]) or seen[-1] <= bound,
                   timeout=SPACE_S, interval=0.5)
    ctx.note("allocated_bytes " + when, seen)
    ctx.check(seen[-1] <= bound, f"the files on the data volume still occupied {seen[-1]} bytes {SPACE_S:.0f} s {when}, "
                                 f"with {used} bytes used (REQ-F1-SNP-007: {bound})")


def judge_stats(ctx, control: Wire, live: int, used: int, when: str) -> None:
    seen = control.stats()
    ctx.check((seen["LiveKeys"], seen["UsedBytes"]) == (live, used),
              f"STATS after {when}: LiveKeys {seen['LiveKeys']}, UsedBytes {seen['UsedBytes']}; expected {live} and "
              f"{used}")


def _renew(channel: Channel, cycle) -> None:
    for _ in range(CYCLES):
        for requests, data in cycle:
            channel.write_all(requests, data)


def judge_growth(ctx, rss: list[int]) -> None:
    growth = min(rss[-5:]) - max(rss[:5])
    ctx.check(growth <= GROWTH, f"rewriting the same {RENEWED * CHANNELS} keys made the resident set size grow by "
                                f"{growth} bytes between the first five and the last five of {len(rss)} rounds "
                                f"(REQ-F1-RES-004: {GROWTH})")


# ---------------------------------------------------------------- F1-D3-E2E-006
CAPACITY = 8 * MIB
BLOCKS = 7                          # values of 1 MiB that take most of the space
RACES = 150
STEP = 1000                         # bytes that every PUT of a race adds
SCARCE = 4000                       # bytes left while small and hopeless PUTs compete
SHARED = 64                         # keys that all connections write
SECONDS = 3.0


def capacity_races(ctx):
    """REQ-F1-RES-005: the capacity check and the change of the used bytes are one step, whoever writes at the same
    moment. Concurrent PUTs fill the free space exactly; a PUT that cannot fit takes no space from one that can;
    writers of the same keys leave the used bytes at the sum of what is stored; and after a power loss the PUTs that
    were refused are still refused."""
    ctx.redeploy(capacity_bytes=CAPACITY)
    before, events = service_snapshot(ctx), len(ctx.lifecycle())
    channels = [Channel(ctx) for _ in range(CHANNELS)]
    try:
        with Wire(ctx) as control:
            store = Store(ctx, control, channels)
            for _ in range(RACES):
                store.race_for_space()
                store.empty_all()
            store.small_beside_hopeless()
            store.same_keys()
            unchanged_services(ctx, before, events)
            store.power_loss()
    finally:
        for channel in channels:
            channel.close()


class Store:
    """A store whose free space the grader sets, and the keys that compete for it."""

    def __init__(self, ctx, control: Wire, channels: list[Channel]):
        self.ctx, self.control, self.channels = ctx, control, channels
        self.rng = random.Random(ctx.seed)
        self.together = threading.Barrier(len(channels))
        lanes = [[b"c%d%014d" % (n, i) for i in range(IN_FLIGHT)] for n in range(len(channels))]
        self.grow = [Shape(ctx.schema, "PUT", KEY_BYTES, bytes(STEP)).batch(keys) for keys in lanes]
        self.little = [Shape(ctx.schema, "PUT", KEY_BYTES, bytes(7)).batch(keys) for keys in lanes]
        self.hopeless = [Shape(ctx.schema, "PUT", KEY_BYTES, bytes(SCARCE + 96)).batch(keys) for keys in lanes]
        self.empty = [Shape(ctx.schema, "PUT", KEY_BYTES, b"").batch(keys) for keys in lanes]
        self.gets = [Shape(ctx.schema, "GET", KEY_BYTES).batch(keys) for keys in lanes]
        self.live = BLOCKS + 1 + len(channels) * IN_FLIGHT
        for i in range(BLOCKS):
            control.put(b"block%011d" % i, bytes(MIB))
        self.empty_all()
        # Without the value of the last block, which sets the free space.
        self.fixed = BLOCKS * (KEY_BYTES + MIB) + (1 + len(channels) * IN_FLIGHT) * KEY_BYTES

    def _leave(self, free: int) -> None:
        self.control.put(b"block-of-any-len", bytes(CAPACITY - self.fixed - free))

    def empty_all(self) -> None:
        run_all([partial(channel.write_all, requests) for channel, requests in zip(self.channels, self.empty)])

    def _stats(self, live: int, used: int, when: str) -> None:
        judge_stats(self.ctx, self.control, live, used, when)

    def _answered(self, channel: Channel, requests: list[bytes], data: bytes) -> list[str]:
        statuses = channel.statuses(channel.exchange(data, len(requests))[1], requests)
        if "INTERNAL" in statuses:
            raise Inconclusive("INTERNAL leaves open whether a write took effect")
        if "OVERLOADED" in statuses:
            time.sleep(RETRY_S)
        return statuses

    def race_for_space(self) -> tuple[int, list[bool]]:
        """Every connection grows 128 empty values by the same length at once, and `fit` of them have room. Returns the
        bytes that are still free, and for every value whether it has grown."""
        fit = self.rng.randrange(IN_FLIGHT // 2, len(self.channels) * IN_FLIGHT - IN_FLIGHT // 2)
        free = fit * STEP + self.rng.randrange(STEP)
        self._leave(free)

        def grow(channel, requests) -> list[str]:
            data = b"".join(requests)
            self.together.wait()
            return self._answered(channel, requests, data)

        results = run_all([partial(grow, *item) for item in zip(self.channels, self.grow)])
        tally = Counter(status for statuses in results for status in statuses)
        executed = tally["OK"] + tally["NO_SPACE"]
        self.ctx.check(executed + tally["OVERLOADED"] == tally.total(), f"PUTs were answered {dict(tally)}")
        self.ctx.check(tally["OK"] == min(fit, executed),
                       f"{executed} concurrent PUTs of {STEP} more bytes each with {free} bytes free: "
                       f"{tally['OK']} were accepted, but {min(fit, executed)} have room")
        left = free - tally["OK"] * STEP
        self._stats(self.live, CAPACITY - left, "concurrent PUTs")
        return left, [status == "OK" for statuses in results for status in statuses]

    def small_beside_hopeless(self) -> None:
        """Half of the connections write values that never fit, the others values that always do."""
        self._leave(SCARCE)
        end = time.monotonic() + SECONDS
        half = len(self.channels) // 2

        def hopeless(channel, requests) -> int:
            data, sent = b"".join(requests), 0
            while time.monotonic() < end:
                statuses = set(self._answered(channel, requests, data))
                self.ctx.check(statuses <= {"NO_SPACE", "OVERLOADED"}, "PUTs that need more than the free bytes were "
                                                                       f"answered {sorted(statuses)}")
                sent += len(requests)
            return sent

        def small(channel, little, empty) -> int:
            batches, sent = ((little, b"".join(little)), (empty, b"".join(empty))), 0
            while time.monotonic() < end:
                for requests, data in batches:
                    channel.write_all(requests, data)
                    sent += len(requests)
            return sent

        sent = run_all([partial(hopeless, *item) for item in zip(self.channels[:half], self.hopeless[:half])]
                       + [partial(small, *item)
                          for item in zip(self.channels[half:], self.little[half:], self.empty[half:])])
        self.ctx.note("competing_puts", {"hopeless": sum(sent[:half]), "small": sum(sent[half:])})
        self._stats(self.live, CAPACITY - SCARCE, "PUTs that never fit beside PUTs that always do")

    def same_keys(self) -> None:
        """All connections write and delete the same keys, with about as much free space as the values need."""
        keys = [b"s%015d" % i for i in range(SHARED)]
        for key in keys:
            self.control.put(key, b"")
        shared = SHARED * KEY_BYTES
        self._leave(shared + SHARED * 2048)
        # Every connection writes a byte of its own.
        work = [[self._mixed_writes(keys, bytes([n])) for _ in range(30)] for n in range(len(self.channels))]
        end = time.monotonic() + SECONDS

        def write(channel, batches) -> int:
            sent = 0
            while time.monotonic() < end:
                for requests, data, allowed in batches:
                    for status, expected in zip(self._answered(channel, requests, data), allowed):
                        self.ctx.check(status in expected, f"a write that may be answered {', '.join(expected)} was "
                                                           f"answered {status}")
                    sent += len(requests)
            return sent

        self.ctx.note("writes_of_the_same_keys", sum(run_all([partial(write, *item)
                                                              for item in zip(self.channels, work)])))
        found = []
        for key in keys:
            reply = self.control.get(key, status=None)
            self.ctx.check(reply.status in ("OK", "NOT_FOUND"), f"GET answered {reply.status}")
            if reply.status == "OK":
                value = reply["Value"]
                self.ctx.check(value == value[:1] * len(value), "a value is a mixture of what two clients have written")
                found.append(len(value))
        self._stats(self.live + len(found), CAPACITY - SHARED * 2048 + sum(found), "concurrent writes of the same keys")
        for key in keys:
            self.control.put(key, b"")
        self.live, self.fixed = self.live + SHARED, self.fixed + shared

    def power_loss(self) -> None:
        """A race for space, and at once a power loss. The store comes back with the PUTs that were accepted, without
        those that were refused, and with exactly the free space that was left."""
        left, grown = self.race_for_space()
        self.ctx.note("power_loss", self.ctx.power_loss(torn=True))
        self.ctx.restart(timeout=90)
        found = []
        with Wire(self.ctx) as self.control, Channel(self.ctx) as channel:
            self._stats(self.live, CAPACITY - left, "the power loss")
            for requests in self.gets:
                _, buf, reads = channel.exchange(b"".join(requests), len(requests))
                answers = sorted((r for _, r in channel.responses(buf, reads)), key=lambda r: r.request_id)
                found += [len(r["Value"]) if r.ok else r.status for r in answers]
            wrong = [(was, is_now) for was, is_now in zip(grown, found) if is_now != (STEP if was else 0)]
            self.ctx.check(not wrong, f"after the power loss {len(wrong)} of {len(grown)} keys do not hold what the "
                                      f"responses to the last PUTs say (accepted, bytes found): {wrong[:5]}")
            largest = CAPACITY - self.fixed - sum(grown) * STEP
            self.control.put(b"block-of-any-len", bytes(largest + 1), status="NO_SPACE")
            self.control.put(b"block-of-any-len", bytes(largest))
            self._stats(self.live, CAPACITY, "a PUT that takes the last free bytes")

    def _mixed_writes(self, keys: list[bytes], fill: bytes) -> tuple[list[bytes], bytes, list[tuple[str, ...]]]:
        """64 writes of random keys, their bytes, and the statuses that each of them may be answered with."""
        requests, allowed = [], []
        for i in range(64):
            key, kind = self.rng.choice(keys), self.rng.randrange(8)
            if kind < 2:
                requests.append(self.ctx.schema.request("DELETE", 1 + i, {"Key": key}))
                allowed.append(("OK", "NOT_FOUND", "OVERLOADED"))
            else:
                # The key is counted already, so an empty value always fits.
                size = 0 if kind == 2 else self.rng.randrange(1, 4097)
                requests.append(self.ctx.schema.request("PUT", 1 + i, {"Key": key, "Value": fill * size}))
                allowed.append(("OK", "NO_SPACE", "OVERLOADED") if size else ("OK", "OVERLOADED"))
        return requests, b"".join(requests), allowed
