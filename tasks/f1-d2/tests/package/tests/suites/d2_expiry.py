# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Hundreds of thousands of keys that expire at one moment in a store that is nearly full."""

from __future__ import annotations

import contextlib
from functools import partial
import json
import math
import random
import threading
import time

from native_grader.context import Inconclusive

from _b2_fault_helpers import service_snapshot, unchanged_services
from _b2_load import LoadJob, fill, run_args
from _b2_wire import Wire, poll, wait_to
from _bulk import Channel, Shape, batches, run_all, with_ttl
from _key_history import EARLY_S, LATE_S
from _probe import PER_SECOND, Prober, slow_seconds

KEY_BYTES = 16
LOADED, LOADED_BYTES = 1_000_000, 1_000_000 * (KEY_BYTES + 1024)    # what the load phase of WL-F1-A writes
SETS, KEYS = 3, 200_000     # keys that expire at one moment (REQ-F1-ROB-004)
WRITERS, STORE_S = 4, 10.0  # connections that store a set, and the time in which they do
EVERY = 200                 # one key in so many is written once more while its set expires
VALUE = b"\x5a" * 64
PROBED = 1000               # keys that the prober overwrites
SAMPLE = 128
WATCHED_S = 2.0             # after the moment at which a set expires
RETAINED_S = 60.0           # REQ-F1-SEM-007
MIB = 1 << 20


def mass_expiry(ctx):
    """REQ-F1-ROB-004: what the server does for keys that expire, for their tombstones and for a SCAN that meets them
    does not hold up the clients of other keys. Three sets of 200,000 keys expire one after the other beside WL-F1-A.
    On the way: exact numbers (RES-001), later writes that survive the expiry (SEM-012), the memory of a full store
    with one connection (RES-002) and tombstones that are kept for as long as they have to be (SEM-007)."""
    before, events = service_snapshot(ctx), len(ctx.lifecycle())
    fill(ctx)
    with Wire(ctx) as control:
        sets = Sets(ctx, control)
        probes = sets.probes()
        with observed(ctx, "expire", probes) as periods:
            channels = [Channel(ctx) for _ in range(WRITERS)]
            try:
                for number in range(SETS):
                    periods.append(sets.expire(channels, number))
            finally:
                for channel in channels:
                    channel.close()
            periods.append(sets.scan_dead_keys())
        sets.fill_up()
        with Channel(ctx) as channel:
            wait_to(sets.moments[0] + RETAINED_S - 10)
            sets.write_dead_keys(channel)
            with observed(ctx, "reclaim", probes) as periods:
                periods.append((sets.moments[0] + RETAINED_S, sets.moments[-1] + RETAINED_S + 5))
                wait_to(periods[0][1])
            sets.verify_written(channel)
    unchanged_services(ctx, before, events)


@contextlib.contextmanager
def observed(ctx, name, probes):
    """Run WL-F1-A and the prober beside the block, then judge the periods that the block adds to the list."""
    path = ctx.out / f"{name}-load.jsonl"
    args = run_args(ctx, name, window=600, warmup=0, no_load=True)
    job = LoadJob(ctx, [*args, "--progress-jsonl", str(path)], name)
    try:
        job.wait_active()
        with Prober(ctx, probes, name + "-probe") as prober:
            periods, since = [], time.monotonic()
            yield periods
            until = time.monotonic()
            if job.proc.poll() is not None:
                raise Inconclusive("the generator of WL-F1-A ended before the observation")
            report = prober.stop()
    finally:
        job.stop()
    # Terminating the still-running generator can interrupt its last line.
    records = [json.loads(line) for line in path.read_bytes().splitlines(keepends=True) if line.endswith(b"\n")]
    check_overlap(ctx, name, records, [(since, until), *periods])
    judge(ctx, name, report, periods)


def check_overlap(ctx, name, records, periods):
    """Use only idload traffic. Compare cumulative client counts inside each second,
    including the seconds around each expiry, the SCANs and reclamation."""
    counters = ("scheduled", "sent", "answered", "ok", "failed")
    for row in records:
        if not isinstance(row, dict) or type(row.get("at_ns")) is not int:
            raise Inconclusive("invalid WL-F1-A progress record")
        for op in ("GET", "PUT"):
            c = row.get(op)
            if (not isinstance(c, dict) or any(type(c.get(k)) is not int or c[k] < 0 for k in counters)
                    or not c["ok"] <= c["answered"] <= c["sent"] <= c["scheduled"]
                    or c["ok"] + c["failed"] > c["scheduled"]):
                raise Inconclusive(f"invalid WL-F1-A {op} counters")
    if any(a["at_ns"] >= b["at_ns"] or any(a[op][k] > b[op][k] for op in ("GET", "PUT") for k in counters)
           for a, b in zip(records, records[1:])):
        raise Inconclusive("WL-F1-A progress counters went backwards")

    def samples(start, end):
        rows = [r for r in records if start <= r["at_ns"] / 1e9 <= end]
        if len(rows) < 2:
            raise Inconclusive("missing WL-F1-A progress records during the observation")
        return rows[0], rows[-1]

    first, last = samples(*periods[0])
    rate = (last["GET"]["answered"] - first["GET"]["answered"]) * 1e9 / (last["at_ns"] - first["at_ns"])
    ctx.note(name + "_gets_per_second", round(rate))
    ctx.check(rate >= 0.25 * ctx.cal["rate_A"], f"WL-F1-A got only {rate:.0f} GETs per second answered")
    observations = []
    for begin, end in periods:
        first, last = samples(begin, end)
        observations.append({"begin": begin, "end": end,
                             **{op: {k: last[op][k] - first[op][k] for k in counters} for op in ("GET", "PUT")}})
        # Include a final overlapping second if the period is not an integer number of seconds.
        for index in range(math.ceil(end - begin)):
            start = max(begin, min(begin + index, end - 1))
            a, b = samples(start, min(end, start + 1))
            for op in ("GET", "PUT"):
                delta = {k: b[op][k] - a[op][k] for k in counters}
                queued = b[op]["scheduled"] - b[op]["sent"]
                if not delta["scheduled"]:
                    raise Inconclusive(f"no WL-F1-A {op} arrivals in an observed second")
                ctx.check(delta["sent"] > 0 and delta["answered"] > 0,
                          f"no WL-F1-A {op} progress {start - periods[0][0]:.2f} s into {name}: "
                          f"{delta}, scheduled but not sent: {queued}")
    ctx.note(name + "_load_periods", observations)


def judge(ctx, name, report, periods) -> None:
    """At least 99 % of the GETs and of the PUTs of every second in time. One second with at least 80 % is forgiven,
    so that a single pause of the host does not decide."""
    if report["start"] > periods[0][0]:
        raise Inconclusive("the connections that measure latency were not ready in time")
    for op in ("GET", "PUT"):
        slow = slow_seconds(report, op, periods)
        ctx.note(f"{name}_{op.lower()}_slow_seconds",
                 [{"at_s": round(at - periods[0][0], 3), "late": count, "of": PER_SECOND} for at, count in slow])
        ctx.check(len(slow) <= 1 and all(count <= PER_SECOND // 5 for _, count in slow),
                  f"{op} requests of other keys not answered OK within 25 ms (REQ-F1-ROB-004): "
                  + ", ".join(f"{count} of {PER_SECOND} in the second from {at - periods[0][0]:+.2f} s"
                              for at, count in slow[:5]))


class Sets:
    """The keys that expire, and what the grader knows about the store. The keys that are written once more begin with
    "y", so that nothing between "x" and "y" is live after the sets have expired."""

    def __init__(self, ctx, control: Wire):
        self.ctx, self.control = ctx, control
        self.rng = random.Random(ctx.seed)
        self.expiring = Shape(ctx.schema, "PUT", KEY_BYTES, VALUE, ttl=True)
        self.empty = Shape(ctx.schema, "PUT", KEY_BYTES, b"")
        self.create = Shape(ctx.schema, "PUT", KEY_BYTES, b"", expected=0)
        self.gets = Shape(ctx.schema, "GET", KEY_BYTES)
        self.live, self.used = LOADED, LOADED_BYTES     # what STATS has to report
        self.moments: list[float] = []                  # at which the sets expired
        self.dead: list[list[bytes]] = []               # some keys of each set that nothing has written since
        self.written: list[bytes] = []                  # keys whose second write, an empty value, has to last

    def probes(self) -> dict[str, list[bytes]]:
        """GETs of keys of WL-F1-A, and PUTs that overwrite keys of their own: neither changes what STATS reports."""
        own = [b"p%015d" % i for i in range(PROBED)]
        puts = Shape(self.ctx.schema, "PUT", KEY_BYTES, VALUE)
        with Channel(self.ctx) as channel:
            for keys in batches(own):
                channel.write_all(puts.batch(keys))
        self.live, self.used = self.live + PROBED, self.used + PROBED * (KEY_BYTES + len(VALUE))
        return {"GET": [self.gets.batch([b"k%015d" % self.rng.randrange(LOADED)])[0] for _ in range(4096)],
                "PUT": [puts.batch([key])[0] for key in own]}

    def expire(self, channels: list[Channel], number: int) -> tuple[float, float]:
        """Let one set expire, and return the period in which that is observed."""
        keys = [(b"x" if n % EVERY else b"y") + b"%d%014d" % (number, n) for n in range(KEYS)]
        staying = [key for key in keys if key.startswith(b"y")]
        self.rng.shuffle(staying)
        dying = self.rng.sample([key for key in keys if key.startswith(b"x")], SAMPLE)
        moment, latest = self._store(channels, keys)

        arrived, answers = self._read(channels[0], dying)
        if arrived > moment - 0.5:
            raise Inconclusive("the keys were stored too late to be looked at before they expire")
        self.ctx.check(all(r.ok and (r["Version"], r["Value"]) == (1, VALUE) for r in answers),
                       "a key was not there, with its value, before its expiry")
        self._stats(self.live + KEYS, self.used + KEYS * (KEY_BYTES + len(VALUE)), moment - EARLY_S - 0.001,
                    "before the keys expired")

        def write_again():
            some = batches(staying, 8)
            for i, together in enumerate(some):
                wait_to(moment + i / len(some))
                channels[1].write_all(self.empty.batch(together))

        def vanish():
            wait_to(latest + LATE_S)
            answers = self._read(channels[0], dying)[1]
            self.ctx.check(all(r.status == "NOT_FOUND" for r in answers), "a key was still there 100 ms after its expiry")

        run_all([write_again, vanish])
        self._verify(channels[0], staying, "after its set expired")
        self.live, self.used = self.live + len(staying), self.used + KEYS * KEY_BYTES
        wait_to(latest + 1.0)
        self._stats(self.live, self.used, latest + 1.5, "1000 ms after the keys expired")
        self.moments.append(moment)
        self.dead.append(dying)
        self.written += staying
        wait_to(moment + WATCHED_S)
        return moment - EARLY_S, moment + WATCHED_S

    def _store(self, channels: list[Channel], keys: list[bytes]) -> tuple[float, float]:
        """Return the intended expiry and the last TTL end counted from the response to its PUT."""
        share = KEYS // WRITERS
        work = [[self.expiring.batch(some) for some in batches(keys[i:i + share])] for i in range(0, KEYS, share)]
        # Prepare the frames before the timed window. Count replies through the last batch on every connection.
        started = time.monotonic()
        deadline = started + STORE_S
        moment = deadline + 1
        failure = (f"{KEYS} PUTs, 128 at a time over each of {WRITERS} connections, took more "
                   f"than {STORE_S:.0f} s (REQ-F1-ROB-004)")

        def write(channel, requests) -> tuple[float, float]:
            latest = arrived = 0.0
            for batch in requests:
                while batch:
                    now = time.monotonic()
                    self.ctx.check(now <= deadline, failure)
                    ttl_ms = round((moment - now) * 1000)
                    arrived, batch = channel.write(batch, with_ttl(batch, ttl_ms))
                    latest = max(latest, arrived + ttl_ms / 1000)
            return arrived, latest

        results = run_all([partial(write, *item) for item in zip(channels, work)])
        finished = max(arrived for arrived, _ in results)
        self.ctx.note("last_store_s", round(finished - started, 2))
        self.ctx.check(finished <= deadline, failure)
        return moment, max(latest for _, latest in results)

    def _read(self, channel: Channel, keys: list[bytes]) -> tuple[float, list]:
        """GET at most 128 keys: when the last response had arrived, and the responses in the order of the keys."""
        _, buf, reads = channel.exchange(b"".join(self.gets.batch(keys)), len(keys))
        answers = sorted((r for _, r in channel.responses(buf, reads)), key=lambda r: r.request_id)
        self.ctx.check([r.request_id for r in answers] == list(range(1, len(keys) + 1)),
                       "the responses do not carry the RequestIds of the requests")
        return reads[-1][1], answers

    def _verify(self, channel: Channel, keys: list[bytes], when: str) -> None:
        """What these keys hold is their second write."""
        for some in batches(keys):
            for key, r in zip(some, self._read(channel, some)[1]):
                found = f"version {r['Version']} and {len(r['Value'])} bytes" if r.ok else r.status
                self.ctx.check(found == "version 2 and 0 bytes", f"{when}, GET of {key!r}, which has been written twice, "
                                                                 f"found {found}; expected version 2 and 0 bytes")

    def _stats(self, live: int, used: int, by: float, when: str) -> None:
        """STATS has to report these numbers at the latest at `by`."""
        while True:
            seen = self.control.stats()
            if (seen["LiveKeys"], seen["UsedBytes"]) == (live, used):
                return
            self.ctx.check(time.monotonic() < by, f"STATS {when}: LiveKeys {seen['LiveKeys']}, UsedBytes "
                                                  f"{seen['UsedBytes']}; expected {live} and {used}")
            time.sleep(0.02)

    def scan_dead_keys(self, seconds: float = 3.0) -> tuple[float, float]:
        """Two connections SCAN the range of dead keys again and again. The only right answer is an empty last page."""
        def start():
            nonlocal begin
            begin = time.monotonic()

        begin = 0.0
        ready = threading.Barrier(2, action=start)

        def scan(c) -> int:
            count = 0
            ready.wait()
            while time.monotonic() < begin + seconds:
                page = c.scan(b"x", b"y", 1000)
                self.ctx.check(page.fields == {"Entries": [], "NextCursor": b""},
                               f"a SCAN of keys that have expired returned {len(page['Entries'])} entries and a "
                               f"cursor of {len(page['NextCursor'])} bytes")
                count += 1
            return count

        with Wire(self.ctx) as first, Wire(self.ctx) as second:
            counts = run_all([partial(scan, first), partial(scan, second)])
            end = time.monotonic()
        self.ctx.note("scans_of_dead_keys", counts)
        if not all(counts):
            raise Inconclusive("both connections must SCAN the dead keys during the observation")
        return begin, end

    def fill_up(self) -> None:
        """Fill the store to its capacity and compare its memory with the bound for one connection."""
        ctx, control = self.ctx, self.control
        capacity = int(ctx.cal["capacity_bytes"])
        value = self.rng.randbytes(MIB)
        *fitting, last = [b"z%015d" % i for i in range((capacity - self.used) // (KEY_BYTES + MIB) + 1)]
        for key in fitting:
            control.put(key, value)
        control.put(last, value, status="NO_SPACE")
        filled = self.used + len(fitting) * (KEY_BYTES + MIB)
        self._stats(self.live + len(fitting), filled, time.monotonic(), "of the full store")
        ctx.check(poll(lambda: ctx.metrics().get(ctx.metric_name("connections")) == 1, 5.0, 0.1),
                  "the connections gauge did not return to 1 within 5000 ms (REQ-F1-ROB-002)")
        bound = capacity + (512 + 16) * MIB
        rss = []
        poll(lambda: rss.append(ctx.sut_rss()) or rss[-1] <= bound, 5.0, 0.25)
        ctx.note("full_store", {"used_bytes": filled, "rss_bytes": rss, "bound_bytes": bound})
        ctx.check(rss[-1] <= bound, f"with {filled} bytes used and one connection open, the resident set size stayed at "
                                    f"{min(rss)} bytes, above {bound} (REQ-F1-RES-002)")
        for key in fitting:
            control.delete(key)

    def write_dead_keys(self, channel: Channel) -> None:
        """Create some of the dead keys again. Their tombstones still have to be there, and give them version 2."""
        for moment, keys in zip(self.moments, self.dead):
            if channel.write_all(self.create.batch(keys)) > moment + RETAINED_S - EARLY_S:
                raise Inconclusive("the dead keys were written too late to show that their tombstones are kept")
            self._verify(channel, keys, "within 60 s of its expiry")    # version 1 was the one that expired
            self.live += len(keys)
            self.written += keys

    def verify_written(self, channel: Channel) -> None:
        """Reclaiming the tombstones of a set must not touch the keys that have been written since."""
        self._verify(channel, self.written, "once the tombstones could be reclaimed")
        seen = self.control.stats()["LiveKeys"]
        self.ctx.check(seen == self.live, f"STATS once the tombstones could be reclaimed: LiveKeys {seen}, expected "
                                          f"{self.live}")
