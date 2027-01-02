# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""What the store holds decides how much memory it takes and what still fits: not how often keys are written, and not
how many clients write at the same moment."""

from __future__ import annotations

from collections import Counter
from functools import partial
import random
import struct
import threading
import time
from typing import NamedTuple

from native_grader.context import Inconclusive

from _b2_fault_helpers import service_snapshot, unchanged_services
from _b2_wire import Wire, version
from _bulk import IN_FLIGHT, RETRY_S, Channel, Shape, run_all

MIB = 1 << 20
KEY_BYTES = 16
CHANNELS = 8

# ---------------------------------------------------------------- F1-D2-FLT-007
RENEWED = 125                       # keys of each connection
ROUNDS, CYCLES = 20, 250            # a cycle renews every key twice and then deletes it
HOUR_MS = 3_600_000
GROWTH = 64 * MIB                   # REQ-F1-RES-004


def renewals(ctx):
    """REQ-F1-RES-004: what a write leaves behind goes when the next write of the key replaces it. 1000 keys are
    renewed and deleted 15,000 times in all, always with a TTL that ends long after the check."""
    ctx.redeploy(capacity_bytes=64 * MIB)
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
        seen, count = control.stats(), RENEWED * CHANNELS
        ctx.check((seen["LiveKeys"], seen["UsedBytes"]) == (count, count * (KEY_BYTES + len(value))),
                  f"STATS after the renewals: LiveKeys {seen['LiveKeys']}, UsedBytes {seen['UsedBytes']}; expected "
                  f"{count} and {count * (KEY_BYTES + len(value))}")
    unchanged_services(ctx, before, events)


def _renew(channel: Channel, cycle) -> None:
    for _ in range(CYCLES):
        for requests, data in cycle:
            channel.write_all(requests, data)


def judge_growth(ctx, rss: list[int]) -> None:
    growth = min(rss[-5:]) - max(rss[:5])
    ctx.check(growth <= GROWTH, f"rewriting the same {RENEWED * CHANNELS} keys made the resident set size grow by "
                                f"{growth} bytes between the first five and the last five of {len(rss)} rounds "
                                f"(REQ-F1-RES-004: {GROWTH})")


# ---------------------------------------------------------------- F1-D2-E2E-005
CAPACITY = 8 * MIB
BLOCKS = 7                          # values of 1 MiB that take most of the space
RACES = 300
MIXED_RACES = 12
STEP = 1000                         # bytes that every PUT of a race adds
SCARCE = 4000                       # bytes left while small and hopeless PUTs compete
SHARED = 64                         # keys that all connections write
SECONDS = 3.0


def capacity_races(ctx):
    """REQ-F1-RES-005: the capacity check and the change of the used bytes are one step, whoever writes at the same
    moment. Concurrent PUTs fill the free space exactly; a PUT that cannot fit takes no space from one that can;
    writers of the same keys leave the used bytes at the sum of what is stored."""
    ctx.redeploy(capacity_bytes=CAPACITY)
    before, events = service_snapshot(ctx), len(ctx.lifecycle())
    channels = [Channel(ctx) for _ in range(CHANNELS)]
    try:
        with Wire(ctx) as control:
            store = Store(ctx, control, channels)
            full = sum(store.race_for_space() for _ in range(RACES))
            ctx.note("races_reaching_capacity", full)
            if not full:
                raise Inconclusive("no capacity race reached a PUT that did not fit")
            store.small_beside_hopeless()
            store.mixed_races()
            store.same_keys()
    finally:
        for channel in channels:
            channel.close()
    unchanged_services(ctx, before, events)


class Write(NamedTuple):
    start: float
    end: float
    key: bytes
    value: bytes | None     # None is DELETE
    status: str
    version: int = 0


def serializable(writes: list[Write], state: dict, free: int, final: dict) -> bool:
    """Check short histories on keys whose bytes count even after DELETE. One order
    must explain every status, every acknowledged version and all the final GETs."""
    if not writes:
        return all(final[k] == (None if value is None else (v, value)) for k, (v, value) in state.items())
    first_end = min(w.end for w in writes)
    for i, w in enumerate(writes):
        if w.start > first_end:
            continue  # a different request had completed before this one started
        version, old = state[w.key]
        growth = len(w.value or b"") - len(old or b"")
        if w.status == "OVERLOADED":
            expected = "OVERLOADED"       # definite, no effect
        elif w.value is None and old is None:
            expected = "NOT_FOUND"
        else:
            expected = "NO_SPACE" if growth > free else "OK"
        if w.status != expected or (w.status == "OK" and w.version != version + 1):
            continue
        after, left = state, free
        if w.status == "OK":
            after, left = {**state, w.key: (w.version, w.value)}, free - growth
        if serializable(writes[:i] + writes[i + 1:], after, left, final):
            return True
    return False


class Store:
    """A store whose free space the grader sets, and the keys that compete for it."""

    def __init__(self, ctx, control: Wire, channels: list[Channel]):
        self.ctx, self.control, self.channels = ctx, control, channels
        self.rng = random.Random(ctx.seed)
        self.mixed_rng = random.Random(ctx.seed)  # keep the large races on their own request sequence
        self.together = threading.Barrier(len(channels))
        lanes = [[b"c%d%014d" % (n, i) for i in range(IN_FLIGHT)] for n in range(len(channels))]
        self.grow = [Shape(ctx.schema, "PUT", KEY_BYTES, bytes(STEP)).batch(keys) for keys in lanes]
        self.little = [Shape(ctx.schema, "PUT", KEY_BYTES, bytes(7)).batch(keys) for keys in lanes]
        self.hopeless = [Shape(ctx.schema, "PUT", KEY_BYTES, bytes(SCARCE + 96)).batch(keys) for keys in lanes]
        self.empty = [Shape(ctx.schema, "PUT", KEY_BYTES, b"").batch(keys) for keys in lanes]
        self.live = BLOCKS + 1 + len(channels) * IN_FLIGHT
        for i in range(BLOCKS):
            control.put(b"block%011d" % i, bytes(MIB))
        self._empty_all()
        # Without the value of the last block, which sets the free space.
        self.fixed = BLOCKS * (KEY_BYTES + MIB) + (1 + len(channels) * IN_FLIGHT) * KEY_BYTES

    def _leave(self, free: int) -> None:
        self.control.put(b"block-of-any-len", bytes(CAPACITY - self.fixed - free))

    def _empty_all(self) -> None:
        run_all([partial(channel.write_all, requests) for channel, requests in zip(self.channels, self.empty)])

    def _stats(self, live: int, used: int, when: str) -> None:
        seen = self.control.stats()
        self.ctx.check((seen["LiveKeys"], seen["UsedBytes"]) == (live, used),
                       f"STATS after {when}: LiveKeys {seen['LiveKeys']}, UsedBytes {seen['UsedBytes']}; expected "
                       f"{live} and {used}")

    def _answered(self, channel: Channel, requests: list[bytes], data: bytes) -> list[str]:
        statuses = channel.statuses(channel.exchange(data, len(requests))[1], requests)
        if "INTERNAL" in statuses:
            raise Inconclusive("INTERNAL leaves open whether a write took effect")
        if "OVERLOADED" in statuses:
            time.sleep(RETRY_S)
        return statuses

    def race_for_space(self) -> bool:
        """Every connection grows 128 empty values by the same length at once, and `fit` of them have room."""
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
        self._stats(self.live, CAPACITY - free + tally["OK"] * STEP, "concurrent PUTs")
        self._empty_all()
        return executed > fit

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

    def _wave(self, requests: list[tuple[bytes, bytes | None]]) -> list[Write]:
        """One write per connection. Keep the request interval even for definite refusals."""
        barrier = threading.Barrier(len(requests))

        def send(channel, rid, key, value):
            op = "DELETE" if value is None else "PUT"
            frame = self.ctx.schema.request(op, rid, {"Key": key, "Value": value})
            barrier.wait()
            start, buf, reads = channel.exchange(frame, 1)
            end, reply = next(channel.responses(buf, reads))
            self.ctx.check(reply.request_id == rid and reply.message == op, "wrong response to a competing write")
            if reply.status == "INTERNAL":
                raise Inconclusive("INTERNAL leaves a competing write indefinite")
            return Write(start, end, key, value, reply.status, reply.fields.get("Version", 0))

        self.mixed_rng.shuffle(requests)
        return run_all([partial(send, self.channels[i], i + 1, *args) for i, args in enumerate(requests)])

    def mixed_races(self) -> None:
        """Two waves on four existing keys. Freeing space by shrinking and deleting
        permits either large expansion but never both. The next wave reuses the keys."""
        keys = [b"c0%014d" % i for i in range(4)]
        a, b, c, d = keys
        histories, contested = [], 0
        for _ in range(MIXED_RACES):
            unit = self.mixed_rng.randrange(520, 960)
            self._leave(9 * unit)
            initial = {}
            for key, size in zip(keys, (3, 2, 0, 2)):
                value = self.mixed_rng.randbytes(size * unit)
                initial[key] = (self.control.put(key, value)["Version"], value)
            free = 2 * unit
            self._stats(self.live, CAPACITY - free, "preparing the mixed race")
            first = self._wave([(a, None), (b, b"b" * (6 * unit)), (c, b"c" * (4 * unit)), (d, b"d" * unit)])
            contested += any(w.status == "OK" and r.status == "NO_SPACE" and w.start <= r.end and r.start <= w.end
                             for w in first for r in first)
            writes = first + self._wave([(b, None), (c, b"x" * unit), (c, None), (b, b"y" * (2 * unit))])
            final = {}
            for key in keys:
                r = self.control.get(key, status=None)
                self.ctx.check(r.status in ("OK", "NOT_FOUND"), f"GET after mixed writes answered {r.status}")
                final[key] = (r["Version"], r["Value"]) if r.status == "OK" else None
            trace = [(w.start, w.end, w.key.decode(), len(w.value) if w.value is not None else None,
                      w.status, w.version) for w in writes]
            histories.append({"free": free, "writes": trace,
                              "initial_versions": [v for v, _ in initial.values()],
                              "final": [None if item is None else (item[0], len(item[1])) for item in final.values()]})
            self.ctx.check(serializable(writes, initial, free, final),
                           f"no serial order of mixed writes explains the replies with {free} bytes free: {trace}")
            live = [v for v in final.values() if v is not None]
            self._stats(self.live - len(keys) + len(live), CAPACITY - 9 * unit + sum(len(v) for _, v in live),
                        "mixed writes")
            for key in keys:
                self.control.put(key, b"")
        self.ctx.note("mixed_races", histories)
        if not contested:
            raise Inconclusive("no overlapping accepted and refused writes in mixed capacity races")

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
