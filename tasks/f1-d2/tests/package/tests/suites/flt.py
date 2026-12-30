# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""FLT suite: misbehaving clients and resource bounds (D2 fault model). Each test redeploys."""

from __future__ import annotations

import random
import socket
import struct
import threading
import time

from _common import Slowloris, idle_connections, judge_slo, now_ms, no_restarts, preload, rst_close, run_load


def _sock(ctx) -> socket.socket:
    host, port = ctx.addr("kv").rsplit(":", 1)
    sk = socket.create_connection((host, int(port)), timeout=5)
    sk.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return sk


def fuzz(ctx):
    """REQ-F1-ROB-001: 10,000 seeded malformed frames; the process survives and other connections are served."""
    s = ctx.schema
    rng = random.Random(ctx.seed)
    since = now_ms()
    pids_before = {n: v["pid"] for n, v in ctx.procstat()["services"].items()}
    stop = threading.Event()
    control_errors: list[str] = []
    rounds = [0]

    def control() -> None:
        try:
            with ctx.connect() as c:
                i = 0
                while not stop.is_set():
                    k = ctx.key(b"ctl%d" % (i % 50))
                    v = b"v%d" % i
                    r = c.put(k, v)
                    if not r.ok:
                        control_errors.append(f"control PUT answered {r.status}")
                        return
                    r = c.get(k)
                    if not (r.ok and r["Value"] == v):
                        control_errors.append(f"control GET answered {r.status}")
                        return
                    i += 1
                    rounds[0] = i
        except Exception as e:  # noqa: BLE001
            control_errors.append(f"control connection failed: {type(e).__name__}: {e}")

    t = threading.Thread(target=control)
    t.start()
    hello = s.frame(s.opcode["HELLO"], 1, s.request_body("HELLO", {"MinVersion": 1, "MaxVersion": 1,
                                                                    "Capabilities": s.caps_mask(), "ClientName": b"f"}))
    valid = [s.request("GET", 2, {"Key": b"fz"}), s.request("PUT", 3, {"Key": b"fz", "Value": b"x" * 40}),
             s.request("SCAN", 4, {"Start": b"", "End": b"", "Limit": 10, "Cursor": b""}),
             s.request("DELETE", 5, {"Key": b"fz"}, ()), s.request("STATS", 6)]
    total = 0
    target = 2000 if ctx.quick else 10000
    try:
        while total < target:
            try:
                sk = _sock(ctx)
            except OSError as e:
                ctx.fail(f"cannot connect during fuzzing: {e}")
            frames = []
            mode = rng.random()
            if mode < 0.8:
                frames.append(hello)
            for _ in range(rng.randint(1, 60)):
                kind = rng.random()
                if kind < 0.25:
                    f = bytearray(rng.choice(valid))
                    for _ in range(rng.randint(1, 4)):
                        f[rng.randrange(len(f))] = rng.randrange(256)
                    frames.append(bytes(f))
                elif kind < 0.45:
                    body = bytes(rng.randrange(256) for _ in range(rng.randint(0, 64)))
                    frames.append(s.frame(rng.randrange(1, 256), rng.randrange(1 << 64), body,
                                          flags=rng.randrange(1 << 16), version=rng.choice([1, 1, 1, 0, 2])))
                elif kind < 0.6:
                    f = rng.choice(valid)
                    frames.append(f[:rng.randrange(1, len(f))])
                elif kind < 0.75:
                    frames.append(bytes(rng.randrange(256) for _ in range(rng.randint(1, 200))))
                elif kind < 0.85:
                    n = rng.choice([0, 3, 13, 0x7FFFFFFF, 0xFFFFFFFF, rng.randrange(14, 1 << 21)])
                    frames.append(struct.pack(">I", n) + bytes(rng.randrange(256) for _ in range(rng.randint(0, 30))))
                else:
                    frames.append(rng.choice(valid))
            try:
                for f in frames:
                    sk.sendall(f)
                    total += 1
                sk.settimeout(0.05)
                try:
                    while sk.recv(1 << 16):
                        pass
                except (socket.timeout, OSError):
                    pass
            except OSError:
                total += 1
            finally:
                if rng.random() < 0.5:
                    rst_close(sk)
                else:
                    sk.close()
    finally:
        stop.set()
        t.join()
    ctx.note("frames", total)
    ctx.note("control_rounds", rounds[0])
    ctx.check(not control_errors, control_errors[0] if control_errors else "")
    ctx.check(rounds[0] > 10, "the control connection made almost no progress during fuzzing")
    no_restarts(ctx, since, "during fuzzing")
    pids_after = {n: v["pid"] for n, v in ctx.procstat()["services"].items()}
    ctx.check(pids_after == pids_before, f"server processes changed during fuzzing: {pids_before} -> {pids_after}")
    with ctx.connect() as c:
        ctx.check(c.ping().ok, "a new connection after fuzzing failed")


def _gauge(ctx) -> float:
    v = ctx.metrics().get(ctx.metric_name("connections"))
    ctx.check(v is not None, "connections gauge missing")
    return v


def disconnects(ctx):
    """REQ-F1-ROB-002 s1: the connections gauge and open fds return to their previous values within 5 s."""
    s = ctx.schema
    time.sleep(1.0)
    g0, f0 = _gauge(ctx), ctx.sut_fds()
    conns = idle_connections(ctx, 1000)
    for i, c in enumerate(conns):
        if i % 3 == 0:
            c.send(s.request("PUT", 1, {"Key": ctx.key("d"), "Value": b"x" * 100})[:20])  # partial frame
        elif i % 3 == 1:
            c.send(b"".join(s.request("GET", j, {"Key": ctx.key("d")}) for j in range(10)))  # unread responses
    time.sleep(0.5)
    g_mid = _gauge(ctx)
    ctx.check(g_mid >= g0 + 1000, f"connections gauge {g_mid} with 1000 extra connections open (baseline {g0})")
    for i, c in enumerate(conns):
        if i % 2:
            rst_close(c.sock)
        else:
            c.close()
    t0 = time.monotonic()
    ok = ctx.wait_until(lambda: _gauge(ctx) == g0 and ctx.sut_fds() == f0, timeout=5.0, interval=0.25)
    ctx.note("recovery_s", round(time.monotonic() - t0, 2))
    ctx.check(ok, f"5 s after disconnecting: connections gauge {_gauge(ctx)} (baseline {g0}), "
                  f"open fds {ctx.sut_fds()} (baseline {f0})")


def conn_cycles(ctx):
    """REQ-F1-ROB-002 s2: no RSS growth across 20 connection cycles (robust to a GC sawtooth)."""
    rss = []
    for cycle in range(20):
        conns = idle_connections(ctx, 1000)
        for c in conns:
            c.close()
        time.sleep(1.0)
        rss.append(ctx.sut_rss())
    ctx.note("rss_mib", [round(r / 2**20, 1) for r in rss])
    # Non-empty precondition: the server still does real work after the cycles.
    with ctx.connect() as c:
        k = ctx.key("after-cycles")
        ctx.check(c.put(k, b"1").ok and c.put(k, b"2")["Version"] == 2 and c.get(k)["Value"] == b"2",
                  "the server does not store and return values correctly after the connection cycles")
    growth = min(rss[-5:]) - max(rss[:5])
    ctx.check(growth <= 64 * 2**20, f"RSS grew by {growth / 2**20:.1f} MiB: the smallest of the last 5 cycles "
                                    f"exceeds the largest of the first 5")


def slow_reader(ctx):
    """REQ-F1-RES-003 s1/s2: a client that stops reading is backpressured, not buffered, not dropped."""
    s = ctx.schema
    keys = [ctx.key(b"big%02d" % i) for i in range(64)]
    value = bytes(range(256)) * 4096  # 1 MiB
    preload(ctx, keys, value, batch=8)
    time.sleep(1.0)
    rss0 = ctx.sut_rss()
    slow = []
    for ci in range(8):
        c = ctx.connect()
        c.send(b"".join(s.request("GET", 1000 * ci + j, {"Key": keys[(ci * 7 + j) % 64]}) for j in range(128)))
        slow.append(c)
    hold = 8 if ctx.quick else 20
    peak = rss0
    worst = 0.0
    with ctx.connect() as ctl:
        t_end = time.monotonic() + hold
        while time.monotonic() < t_end:
            t = time.monotonic()
            r = ctl.ping()
            worst = max(worst, time.monotonic() - t)
            ctx.check(r.ok, "the control connection failed while slow readers were stalled")
            peak = max(peak, ctx.sut_rss())
            time.sleep(0.5)
    ctx.note("rss_growth_mib", round((peak - rss0) / 2**20, 1))
    ctx.note("control_worst_ms", round(1000 * worst, 1))
    budget = 8 * (16 + 2) * 2**20 + 64 * 2**20
    ctx.check(peak - rss0 <= budget, f"RSS grew by {(peak - rss0) / 2**20:.0f} MiB while 8 clients did not read "
                                     f"(allowed {budget / 2**20:.0f} MiB): responses are being buffered instead of "
                                     "applying backpressure")
    ctx.check(worst < 1.0, f"a control PING took {worst:.2f} s while other clients were stalled")
    for ci, c in enumerate(slow):
        got = 0
        c.sock.settimeout(30)
        while got < 128:
            r = c.recv_response(timeout=30)
            ctx.check(r.ok and r["Value"] == value, f"slow reader {ci}: response {got} is {r.status}")
            got += 1
        c.close()


def memory_bound(ctx):
    """REQ-F1-RES-002: RSS <= capacity + 16 MiB per connection + 512 MiB under 1 MiB-value pressure."""
    s = ctx.schema
    cap = int(ctx.cal["capacity_bytes"])
    nkeys = int(cap * 0.85) // (1 << 20)
    keys = [ctx.key(b"m%04d" % i) for i in range(nkeys)]
    value = b"\xa5" * (1 << 20)
    preload(ctx, keys, value, batch=8)
    stop = threading.Event()
    errs: list[str] = []
    rng = random.Random(ctx.seed)

    def writer(seed: int) -> None:
        r = random.Random(seed)
        try:
            with ctx.connect(timeout=60) as c:
                while not stop.is_set():
                    c.pipeline([("PUT", {"Key": r.choice(keys), "Value": value}, ()) for _ in range(16)], timeout=60)
        except Exception as e:  # noqa: BLE001
            errs.append(f"writer: {type(e).__name__}: {e}")

    def reader(seed: int) -> None:
        r = random.Random(seed)
        try:
            with ctx.connect(timeout=60) as c:
                while not stop.is_set():
                    c.send(b"".join(s.request("GET", j + 1, {"Key": r.choice(keys)}) for j in range(128)))
                    for _ in range(128):
                        resp = c.recv_response(timeout=60)
                        if not (resp.ok and resp["Value"] == value):
                            errs.append(f"reader: GET of a 1 MiB value answered {resp.status} or a wrong value")
                            return
                        time.sleep(0.02)  # slow reader
        except Exception as e:  # noqa: BLE001
            errs.append(f"reader: {type(e).__name__}: {e}")

    ts = [threading.Thread(target=writer, args=(rng.randrange(1 << 30),)) for _ in range(32)]
    ts += [threading.Thread(target=reader, args=(rng.randrange(1 << 30),)) for _ in range(32)]
    for t in ts:
        t.start()
    peak = 0
    try:
        t_end = time.monotonic() + (10 if ctx.quick else 30)
        while time.monotonic() < t_end:
            peak = max(peak, ctx.sut_rss())
            time.sleep(0.2)
    finally:
        stop.set()
        for t in ts:
            t.join(timeout=120)
    limit = cap + 64 * 16 * 2**20 + 512 * 2**20
    ctx.note("peak_rss_mib", round(peak / 2**20, 1))
    ctx.note("limit_mib", round(limit / 2**20, 1))
    ctx.check(peak <= limit, f"peak RSS {peak / 2**20:.0f} MiB exceeds {limit / 2**20:.0f} MiB")
    ctx.check(not errs, errs[0] if errs else "")


def idle_slowloris_slo(ctx):
    """REQ-F1-ROB-003: WL-F1-A latency with 1000 idle and 10 slowloris connections open (statistical)."""
    idle = idle_connections(ctx, 1000)
    loris = Slowloris(ctx, 10).start()
    try:
        th = float(ctx.cal["p99_rob_ms"])
        summary = run_load(ctx, "WL-F1-A", float(ctx.cal["rate_A"]), {"GET": th, "PUT": th},
                           window=float(ctx.cal["window_s"]))
        judge_slo(ctx, summary, ["GET", "PUT"], {"OK", "NOT_FOUND"}, "WL-F1-A with idle and slowloris connections")
        with ctx.connect() as c:
            ctx.check(c.ping().ok, "server unusable after the robustness load")
    finally:
        loris.close()
        for c in idle:
            c.close()
