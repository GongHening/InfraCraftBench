# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Keys that expire while every operation looks at them, and across a power loss."""

from __future__ import annotations

from collections import defaultdict
from functools import partial
import itertools
import random
import time
from typing import NamedTuple

from native_grader.context import Inconclusive

from _b2_wire import Wire, wait_to
from _bulk import Channel, batches, run_all, with_ttl
from _key_history import LATE_S, RETENTION_S, Op, describe, explained

CHANNELS = 8
GROUPS, GROUP = 120, 48             # the keys of a group expire at the same moment
FIRST_S, SPACING_S = 0.5, 0.100     # when the first group expires, and the time between two groups
# When the requests of a group are sent, relative to its moment:
ARMED_S = (-0.400, -0.200)          # the PUTs with a TTL
BEFORE_S = (-0.140, -0.060)         # a GET of every key, which has to find it
CLOSE_S = (-0.003, 0.005)           # most servers act on the moment at once, and ...
WIDE_S = (-0.050, 0.105)            # ... all of them have to within these bounds (kvp.md Section 1.5)
AFTER_S = (0.005, 1.000)            # writes that find a key expired, whatever the server has done about it so far
RENEWED_MS, LASTING_MS = 250, 600_000
# Keys that expire around the power loss: before it, while no server runs, during the recovery and after it.
CUT_S = 1.0                         # when the power is cut, counted from the moment at which they are written
ENDS_S = (0.5, 4.0)                 # when the first and the last of them expire
ENDINGS, TOGETHER = 36, 8           # moments between these two, and the keys that expire at each of them


class Plan(NamedTuple):
    """One request, and what the checker has to know about it."""
    kind: str                       # GET, SCAN, PUT or DELETE
    key: bytes                      # of a SCAN: Start
    value: bytes = b""
    expected: int | None = None
    ttl_ms: int | None = None
    end: bytes = b""                # of a SCAN

    def encode(self, schema, request_id: int) -> bytes:
        flags = [name for name, used in (("CONDITIONAL", self.expected is not None), ("TTL", self.ttl_ms is not None))
                 if used]
        return schema.request(self.kind, request_id,
                              {"Key": self.key, "Value": self.value, "ExpectedVersion": self.expected,
                               "TtlMs": self.ttl_ms, "Start": self.key, "End": self.end, "Limit": GROUP,
                               "Cursor": b""}, flags)


class Step(NamedTuple):
    """Requests that one connection sends together."""
    at: float                       # seconds after the start
    plans: list[Plan]
    moment: float | None = None     # PUTs that get the TTL that ends then


def expiry_races(ctx):
    """REQ-F1-SEM-012, SEM-013 and SEM-001: every operation agrees on when a key expires. Groups of keys expire while
    eight connections read, scan, renew, delete and create them; for each key there has to be an order of all of it
    that explains every response. At the end GET, SCAN and STATS have to agree. REQ-F1-SEM-006: a power loss changes
    none of this, neither for these keys nor for others that expire around it."""
    schedule = race_schedule(random.Random(ctx.seed))
    last = [Step(0.0, [Plan("GET", key) for key in some])
            for some in batches([key for group in range(GROUPS) for key in _keys(group)])]
    channels = [Channel(ctx) for _ in range(CHANNELS)]
    try:
        frames = [_frames(ctx.schema, steps) for steps in schedule]
        start = time.monotonic() + 0.2
        logs = run_all([partial(_play, *item, start) for item in zip(channels, schedule, frames)])
        # The last TTL runs out, and the used bytes follow within a second (kvp.md Section 1.7).
        settled = time.monotonic() + RENEWED_MS / 1000 + LATE_S + 1.0
        logs.append(_play(channels[0], last, _frames(ctx.schema, last), settled))
        histories = _histories(ctx, channels[0], logs)
    finally:
        for channel in channels:
            channel.close()
    judge_histories(ctx, histories)
    seen_on_both_sides(ctx, histories)
    with Wire(ctx) as control:
        _agree(ctx, control, histories)
    power_loss(ctx, histories)


def power_loss(ctx, histories: dict[bytes, list[Op]]) -> None:
    """Cut the power while keys expire. A key that has expired by then, or while no server runs, is a tombstone like
    any other. Recreating it continues its versions unless it could have been reclaimed."""
    moments = [ENDS_S[0] + i * (ENDS_S[1] - ENDS_S[0]) / (ENDINGS - 1) for i in range(ENDINGS)]
    dying = [[b"g%05d%02d" % (n, i) for i in range(TOGETHER)] for n in range(ENDINGS)]
    steps = [Step(0.0, [Plan("PUT", key, b"around the power loss", ttl_ms=0) for key in keys], moment)
             for keys, moment in zip(dying, moments)]
    with Channel(ctx) as channel:
        start = time.monotonic()
        logs = [_play(channel, steps, _frames(ctx.schema, steps), start)]
    wait_to(start + CUT_S)
    ctx.note("power_loss", ctx.power_loss(torn=True))
    ctx.restart(timeout=90)
    everything = [*histories, *itertools.chain(*dying)]
    with Channel(ctx) as channel:
        def ask(plans: list[Plan]) -> None:
            some = [Step(0.0, part) for part in batches(plans)]
            logs.append(_play(channel, some, _frames(ctx.schema, some), 0.0))

        ask([Plan("GET", key) for key in everything])
        ask([Plan("PUT", key, b"again", expected=0) for key in everything])     # fails for the keys that are live
        wait_to(start + ENDS_S[1] + LATE_S + 1.0)       # as above: the used bytes follow within a second
        ask([Plan("PUT", key, b"again", expected=0) for keys in dying for key in keys])
        ask([Plan("GET", key) for key in everything])
        for key, ops in _histories(ctx, channel, logs).items():
            histories[key] += ops
    judge_histories(ctx, histories)
    with Wire(ctx) as control:
        _agree(ctx, control, histories)


def _keys(group: int) -> list[bytes]:
    return [b"e%04d%03d" % (group, i) for i in range(GROUP)]


def race_schedule(rng: random.Random) -> list[list[Step]]:
    """What each connection sends, in the order of time."""
    lanes: list[list[Step]] = [[] for _ in range(CHANNELS)]
    serial = itertools.count()

    def value() -> bytes:
        return b"%06d" % next(serial) + b"." * rng.randrange(40)

    for group in range(GROUPS):
        moment, keys = FIRST_S + group * SPACING_S, _keys(group)
        lanes[group % CHANNELS].append(Step(moment + rng.uniform(*ARMED_S),
                                            [Plan("PUT", key, value(), ttl_ms=0) for key in keys], moment))
        rng.choice(lanes).append(Step(moment + rng.uniform(*BEFORE_S), [Plan("GET", key) for key in keys]))
        shots = []
        for lane in lanes:
            own = [Step(moment + rng.uniform(*window), [Plan("GET", key) for key in rng.sample(keys, 10)])
                   for window in (CLOSE_S, WIDE_S) for _ in range(3)]
            rng.choice(own).plans.append(Plan("SCAN", keys[0], end=keys[-1] + b"\0"))
            lane.extend(own)
            shots.extend(own)
        for key in keys:
            for plan in _competition(rng, key, value):
                rng.choice(shots).plans.append(plan)
            if rng.randrange(3) == 0:
                late = Plan("PUT", key, value(), expected=rng.choice((None, 0)))
                rng.choice(lanes).append(Step(moment + rng.uniform(*AFTER_S), [Plan("GET", key), late]))
    return [sorted(lane, key=lambda step: step.at) for lane in lanes]


def _competition(rng: random.Random, key: bytes, value) -> list[Plan]:
    """The writes that compete with the expiry of a key whose version is 1."""
    create = partial(Plan, "PUT", key, expected=0)
    renew = partial(Plan, "PUT", key, expected=1, ttl_ms=rng.choice((RENEWED_MS, LASTING_MS)))
    return rng.choice((lambda: [],
                       lambda: [create(value=value()), create(value=value())],
                       lambda: [renew(value=value()), create(value=value())],
                       lambda: [Plan("PUT", key, value())],
                       lambda: [Plan("DELETE", key, expected=1), create(value=value())],
                       lambda: [Plan("DELETE", key), Plan("PUT", key, value())]))()


def _frames(schema, steps: list[Step]) -> list:
    """The bytes of every step; for one that waits for its TTL, its requests without it."""
    encoded = [[plan.encode(schema, 1 + i) for i, plan in enumerate(step.plans)] for step in steps]
    return [b"".join(requests) if step.moment is None else [request[:-8] for request in requests]
            for step, requests in zip(steps, encoded)]


def _play(channel: Channel, steps: list[Step], frames: list, start: float) -> list[tuple]:
    log = []
    for step, data in zip(steps, frames):
        wait_to(start + step.at)
        ttl_ms = None
        if step.moment is not None:
            ttl_ms = max(1, round((start + step.moment - time.monotonic()) * 1000))
            data = with_ttl(data, ttl_ms)
        log.append((step.plans, ttl_ms, *channel.exchange(data, len(step.plans))))
    return log


def _histories(ctx, channel: Channel, logs: list[list[tuple]]) -> dict[bytes, list[Op]]:
    """What happened to every key. A request that was answered OVERLOADED has had no effect and is left out."""
    histories: dict[bytes, list[Op]] = defaultdict(list)
    missing = []        # keys that a SCAN of their group did not return
    for plans, ttl_ms, sent, buf, reads in itertools.chain(*logs):
        answered = set()
        for arrived, r in channel.responses(buf, reads):
            ctx.check(1 <= r.request_id <= len(plans) and r.request_id not in answered,
                      "a response with the RequestId of no request in flight")
            answered.add(r.request_id)
            plan = plans[r.request_id - 1]
            if r.status == "INTERNAL":
                raise Inconclusive("INTERNAL leaves open whether an operation took effect")
            if r.status == "OVERLOADED" and plan.kind != "GET":
                continue
            if plan.kind == "SCAN":
                ctx.check(r.ok, f"a SCAN was answered {r.status}")
                found = {entry["Key"] for entry in r["Entries"]}
                for entry in r["Entries"]:
                    histories[entry["Key"]].append(Op(sent, arrived, "SCAN", "OK", entry["Version"], entry["Value"]))
                if not r["NextCursor"]:
                    missing += [(key, sent, arrived) for key in _keys(int(plan.key[1:5])) if key not in found]
                continue
            ctx.check(r.status in ("OK", "NOT_FOUND", "VERSION_MISMATCH"), f"a {plan.kind} was answered {r.status}")
            ttl = plan.ttl_ms if ttl_ms is None else ttl_ms
            histories[plan.key].append(Op(
                sent, arrived, plan.kind, r.status, r.fields.get("Version", 0),
                r.fields.get("Value", b"") if plan.kind == "GET" else plan.value,
                plan.expected, None if ttl is None else ttl / 1000))
    for key, sent, arrived in missing:
        # A key that is written during the SCAN may or may not appear. Any other one was not live at some point of it.
        if not any(op.kind in ("PUT", "DELETE") and op.status == "OK" and op.start <= arrived and op.end >= sent
                   for op in histories[key]):
            histories[key].append(Op(sent, arrived, "SCAN", "NOT_FOUND"))
    return histories


def judge_histories(ctx, histories: dict[bytes, list[Op]]) -> None:
    ctx.note("operations", sum(map(len, histories.values())))
    for key, ops in histories.items():
        ctx.check(explained(ops), f"no order of the operations on key {key!r} and one expiry explains the responses "
                                  f"(times in ms): {describe(ops)}")


def seen_on_both_sides(ctx, histories: dict[bytes, list[Op]]) -> None:
    """The verdict means something if many keys were found alive by one request and expired by another one."""
    crossed = sum(any(op.version == 1 and op.kind in ("GET", "SCAN") for op in ops)
                  and any(op.status == "NOT_FOUND" or (op.expected == 0 and op.status == "OK") for op in ops)
                  for ops in histories.values())
    ctx.note("keys_seen_on_both_sides", crossed)
    if crossed < len(histories) // 4:
        raise Inconclusive(f"only {crossed} of {len(histories)} keys were seen before and after their expiry")


def _agree(ctx, control: Wire, histories: dict[bytes, list[Op]]) -> None:
    """The last GET of every key, a SCAN of all of them and STATS describe the same store."""
    last = {key: max(ops, key=lambda op: op.start) for key, ops in histories.items()}
    alive = sorted((key, op.version, op.value) for key, op in last.items() if op.status == "OK")
    entries, cursor = [], b""
    while True:
        page = control.scan(cursor=cursor)
        entries += [(entry["Key"], entry["Version"], entry["Value"]) for entry in page["Entries"]]
        cursor = page["NextCursor"]
        if not cursor:
            break
    ctx.check(entries == alive, f"SCAN returns {len(entries)} entries, GET found {len(alive)} keys alive, and they "
                                "are not the same")
    written = [key for key, ops in histories.items() if any(op.kind == "PUT" and op.status == "OK" for op in ops)]
    full = sum(map(len, written)) + sum(len(value) for _, _, value in alive)
    seen = control.stats()
    saved = full - seen["UsedBytes"]
    # If a recreation was refused (OVERLOADED), an old tombstone may
    # still be absent. Its size can be saved only if a fresh v1 would
    # have been legal at the time of STATS. Bit n means n bytes fit.
    possible = 1
    if 0 < saved <= full:
        at = time.monotonic()
        for key in written:
            ops = histories[key]
            if (last[key].status == "NOT_FOUND" and min(op.start for op in ops) + RETENTION_S <= at
                    and explained([*ops, Op(at, at, "PUT", "OK", 1)])):
                possible |= possible << len(key)
    ctx.check(seen["LiveKeys"] == len(alive) and 0 <= saved <= full and possible & (1 << saved),
              f"STATS once every TTL has ended: LiveKeys {seen['LiveKeys']}, UsedBytes {seen['UsedBytes']}; "
              f"expected {len(alive)} live keys and {full} bytes minus eligible tombstones")
