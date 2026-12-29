# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""COMP suite: operation semantics through the protocol (protocol + engine, RDT layer 1).

Deterministic unless noted; shares one deployment except capacity_exact (redeploy).
"""

from __future__ import annotations

import threading
import time

from cbtools.grader.promparse import Exposition


def _v(ctx, r, what: str, version: int) -> None:
    ctx.check(r.ok, f"{what}: answered {r.status}, expected OK")
    ctx.check(r["Version"] == version, f"{what}: Version {r['Version']}, expected {version}")


def _st(ctx, r, what: str, status: str) -> None:
    ctx.check(r.status == status, f"{what}: answered {r.status}, expected {status}")


def version_sequence(ctx):
    """REQ-F1-SEM-002 s1/s2, SEM-008: the version table of kvp.md 1.2."""
    a, b = ctx.key("a"), ctx.key("b")
    with ctx.connect() as c:
        _v(ctx, c.put(a, b"x"), "first PUT", 1)
        _v(ctx, c.put(a, b"y"), "second PUT", 2)
        _v(ctx, c.delete(a), "DELETE of a live key", 3)
        _st(ctx, c.get(a), "GET after DELETE", "NOT_FOUND")
        _st(ctx, c.delete(a), "DELETE of a deleted key", "NOT_FOUND")
        _v(ctx, c.put(a, b"z", ttl_ms=300), "PUT after DELETE (tombstone retained)", 4)
        r = c.get(a)
        ctx.check(r.ok and r["Version"] == 4 and r["Value"] == b"z", f"GET before expiry: {r.status} {r.fields}")
        time.sleep(0.6)
        _st(ctx, c.get(a), "GET after expiry", "NOT_FOUND")
        _st(ctx, c.delete(a), "DELETE of an expired key", "NOT_FOUND")
        _v(ctx, c.put(a, b"w"), "PUT after expiry (expiry keeps the version)", 5)
        r = c.get(a)
        ctx.check(r.ok and r["Version"] == 5 and r["Value"] == b"w", f"GET after re-PUT: {r.status} {r.fields}")
        # Many writes: +1 each.
        for i in range(6, 40):
            _v(ctx, c.put(b, b"%d" % i), f"PUT #{i - 5} of a fresh key", i - 5)
        _v(ctx, c.delete(b), "DELETE after 34 PUTs", 35)
        _v(ctx, c.put(b, b"again"), "PUT after that DELETE", 36)


def conditional_matrix(ctx):
    """REQ-F1-SEM-003: match versions of absent, live, tombstoned and expired keys."""
    with ctx.connect() as c:
        k = ctx.key("absent")
        _st(ctx, c.put(k, b"v", expected=1), "conditional PUT expected 1 on an absent key", "VERSION_MISMATCH")
        _st(ctx, c.get(k), "after the mismatch", "NOT_FOUND")
        _v(ctx, c.put(k, b"v", expected=0), "create-if-absent", 1)
        _st(ctx, c.put(k, b"w", expected=0), "create-if-absent on a live key", "VERSION_MISMATCH")
        _st(ctx, c.put(k, b"w", expected=7), "conditional PUT with a wrong version", "VERSION_MISMATCH")
        r = c.get(k)
        ctx.check(r.ok and r["Value"] == b"v" and r["Version"] == 1, "a mismatched PUT must have no effect")
        _v(ctx, c.put(k, b"w", expected=1), "conditional PUT with the right version", 2)
        # Tombstone with version 3: ExpectedVersion 3 must not match.
        _v(ctx, c.delete(k, expected=2), "conditional DELETE with the right version", 3)
        _st(ctx, c.put(k, b"t", expected=3), "conditional PUT expecting the tombstone's version", "VERSION_MISMATCH")
        _st(ctx, c.delete(k, expected=3), "conditional DELETE expecting the tombstone's version", "VERSION_MISMATCH")
        _st(ctx, c.delete(k, expected=0), "conditional DELETE expected 0 on a deleted key", "NOT_FOUND")
        _v(ctx, c.put(k, b"t", expected=0), "create-if-absent on a tombstone", 4)
        _st(ctx, c.delete(k, expected=0), "conditional DELETE expected 0 on a live key", "VERSION_MISMATCH")
        r = c.get(k)
        ctx.check(r.ok and r["Version"] == 4, "a mismatched DELETE must have no effect")
        # Expired key: match version 0.
        e = ctx.key("exp")
        _v(ctx, c.put(e, b"1", ttl_ms=200), "PUT with TTL", 1)
        time.sleep(0.5)
        _st(ctx, c.put(e, b"2", expected=1), "conditional PUT expecting the expired version", "VERSION_MISMATCH")
        _v(ctx, c.put(e, b"2", expected=0), "create-if-absent on an expired key", 2)


def tombstone_retention(ctx):
    """REQ-F1-SEM-007 s1, SEM-002 s2: a PUT within 60 s of a DELETE continues the version."""
    delays = [1.0, 20.0, 50.0] if ctx.quick else [1.0, 30.0, 58.0]
    keys = [ctx.key(f"t{i}") for i in range(len(delays))]
    with ctx.connect() as c:
        for k in keys:
            for _ in range(3):
                c.put(k, b"x")
            _v(ctx, c.delete(k), "DELETE", 4)
        t0 = time.monotonic()
        for k, d in zip(keys, delays):
            time.sleep(max(0.0, t0 + d - time.monotonic()))
            _v(ctx, c.put(k, b"y"), f"PUT {d:.0f} s after DELETE", 5)


def ttl_bounds(ctx):
    """REQ-F1-SEM-005: visible until t - 50 ms after the PUT was issued; gone from t + 100 ms after the ack."""
    ttls = [300, 1000, 2500]
    with ctx.connect() as c, ctx.connect() as g:
        for t in ttls:
            k = ctx.key(f"ttl{t}")
            ti = time.monotonic()
            r = c.put(k, b"v", ttl_ms=t)
            ta = time.monotonic()
            ctx.check(r.ok, f"PUT with TtlMs {t}: {r.status}")
            # A GET that completes no later than ti + t - 50 ms must see the key.
            target = ti + (t - 50) / 1000 - 0.02
            time.sleep(max(0.0, target - time.monotonic()))
            gi = time.monotonic()
            r = g.get(k)
            gd = time.monotonic()
            if gd <= ti + (t - 50) / 1000:
                ctx.check(r.ok, f"TtlMs {t}: GET completing {1000 * (gd - ti):.0f} ms after the PUT was issued "
                                f"returned {r.status}; the key must still be visible")
            else:
                ctx.note(f"ttl{t}_late_probe", round(1000 * (gd - ti), 1))
            # A GET issued at least t + 100 ms after the ack must not see it.
            time.sleep(max(0.0, ta + (t + 100) / 1000 - time.monotonic()))
            r = g.get(k)
            ctx.check(r.status == "NOT_FOUND",
                      f"TtlMs {t}: GET issued {1000 * (time.monotonic() - ta):.0f} ms after the ack returned "
                      f"{r.status}; TtlMs is in milliseconds")


def ttl_cleared(ctx):
    """REQ-F1-SEM-011 and SEM-005: a PUT without TTL clears the expiry; a new TTL replaces the old one."""
    with ctx.connect() as c:
        a, b = ctx.key("clear"), ctx.key("replace")
        c.put(a, b"1", ttl_ms=300)
        _v(ctx, c.put(a, b"2"), "PUT without TTL over a TTL key", 2)
        time.sleep(0.7)
        r = c.get(a)
        ctx.check(r.ok and r["Value"] == b"2", f"a key re-written without TTL expired ({r.status})")
        c.put(b, b"1", ttl_ms=60_000)
        c.put(b, b"2", ttl_ms=300)
        time.sleep(0.5)
        _st(ctx, c.get(b), "after a shorter TTL replaced a longer one", "NOT_FOUND")


def scan_static(ctx):
    """REQ-F1-SEM-004, SEM-009, SEM-010 without concurrency: order, bounds, pagination, cursors."""
    p = ctx.key("scan/")
    suffixes = [b"\x00", b"\x00\x00", b"a", b"a\x00", b"ab", b"b", b"\x7f", b"\x80", b"\xfe", b"\xff", b"\xff\xff"]
    with ctx.connect() as c, ctx.connect() as c2:
        versions = {}
        for i, s_ in enumerate(suffixes):
            for _ in range(i % 3 + 1):
                r = c.put(p + s_, b"val-" + s_)
            versions[p + s_] = r["Version"]
        c.put(p + b"dead", b"x")
        c.delete(p + b"dead")
        c.put(p + b"exp", b"x", ttl_ms=100)
        time.sleep(0.3)
        want = sorted(versions)  # Python sorts bytes as unsigned memcmp, prefix first
        for limit in (1, 2, 3, 1000):
            ents, pages = c.scan_all(p, p + b"\xff\xff\xff", limit)
            for pg in pages:
                ctx.check(pg.ok, f"SCAN page: {pg.status}")
                ctx.check(len(pg["Entries"]) <= limit, f"a page held {len(pg['Entries'])} entries with Limit {limit}")
                if not pg["Entries"]:
                    ctx.check(pg["NextCursor"] == b"", "a page with no entries carried a NextCursor")
            got = [e["Key"] for e in ents]
            ctx.check(got == want, f"SCAN Limit {limit}: keys {got[:6]}... != expected order {want[:6]}...")
            for e in ents:
                ctx.check(e["Version"] == versions[e["Key"]] and e["Value"] == b"val-" + e["Key"][len(p):],
                          f"SCAN entry {e['Key']!r} has a wrong version or value")
        ents, _ = c.scan_all(p + b"a", p + b"b", 10)
        ctx.check([e["Key"] for e in ents] == [p + b"a", p + b"a\x00", p + b"ab"],
                  f"SCAN [a, b): {[e['Key'] for e in ents]}")
        for start, end in [(p + b"b", p + b"a"), (p + b"b", p + b"b")]:
            r = c.scan(start, end, 10)
            ctx.check(r.ok and r["Entries"] == [] and r["NextCursor"] == b"",
                      f"SCAN with End <= Start must be empty with an empty cursor: {r.status} {r.fields}")
        # Continue a scan on another connection with the cursor (no per-scan state).
        r = c.scan(p, p + b"\xff\xff\xff", 3)
        ctx.check(r.ok and len(r["Entries"]) >= 1 and r["NextCursor"], f"first page: {r.status}")
        seen = [e["Key"] for e in r["Entries"]]
        cur = r["NextCursor"]
        while cur:
            r2 = c2.scan(p, p + b"\xff\xff\xff", 3, cur)
            ctx.check(r2.ok, f"cursor presented on another connection: {r2.status}")
            seen += [e["Key"] for e in r2["Entries"]]
            cur = r2["NextCursor"]
        ctx.check(seen == want, "a scan continued on another connection returned the wrong keys")


def scan_large_values(ctx):
    """REQ-F1-SEM-004 s2: pages stay within one frame and hold at least one entry."""
    p = ctx.key("big/")
    with ctx.connect() as c:
        for i in range(5):
            r = c.put(p + b"%d" % i, bytes([65 + i]) * (900 * 1024))
            ctx.check(r.ok, f"PUT of a 900 KiB value: {r.status}")
        ents, pages = c.scan_all(p, p + b"\xff", 1000)
        ctx.check(all(pg.ok for pg in pages), "SCAN over large values failed")
        ctx.check(len(ents) == 5, f"SCAN over 5 large values returned {len(ents)}")
        for pg in pages[:-1]:
            ctx.check(len(pg["Entries"]) >= 1, "a non-final page held no entries")
        for i in range(5):
            c.delete(p + b"%d" % i)


def capacity_exact(ctx):
    """REQ-F1-RES-001 s1/s2 and the used-bytes formula of kvp.md 1.7 (fresh deployment, capacity 1 MiB)."""
    cap = 1 << 20
    ctx.redeploy(capacity_bytes=cap)
    with ctx.connect() as c:
        st = c.stats()
        ctx.check(st.ok and st["CapacityBytes"] == cap, f"STATS CapacityBytes {st.fields} != {cap}")
        base = st["UsedBytes"]
        ctx.check(base == 0, f"a fresh deployment reports UsedBytes {base}")
        k1, k2, k3 = b"k1", b"key2", b"z"
        v1 = cap - len(k1) - len(k2) - 6 - 10
        _v(ctx, c.put(k1, b"a" * v1), "PUT k1", 1)
        _v(ctx, c.put(k2, b"b" * 16), "PUT k2 up to exactly the capacity - 0", 1)
        ctx.check(c.stats()["UsedBytes"] == cap, f"UsedBytes {c.stats()['UsedBytes']} != capacity {cap}")
        r = c.put(k3, b"")
        ctx.check(r.status == "NO_SPACE", f"PUT of 1 more byte at full capacity answered {r.status}, expected NO_SPACE")
        r = c.put(k2, b"b" * 17)
        ctx.check(r.status == "NO_SPACE", f"growing a value past the capacity answered {r.status}")
        _st(ctx, c.get(k3), "after NO_SPACE", "NOT_FOUND")
        r = c.get(k2)
        ctx.check(r.ok and len(r["Value"]) == 16, "a PUT answered NO_SPACE must have no effect")
        _v(ctx, c.put(k2, b"b" * 15), "shrinking a value", 2)
        ctx.check(c.stats()["UsedBytes"] == cap - 1, "UsedBytes after shrinking by 1 byte")
        _v(ctx, c.put(k3, b""), "PUT that fits exactly again", 1)
        _v(ctx, c.delete(k1), "DELETE k1", 2)
        used = c.stats()["UsedBytes"]
        ctx.check(used == len(k1) + len(k2) + 15 + len(k3),
                  f"UsedBytes after DELETE is {used}; the tombstone keeps only its key bytes")
        _v(ctx, c.put(k1, b"a" * 100), "PUT over the tombstone", 3)
        ctx.check(c.stats()["UsedBytes"] == len(k1) + 100 + len(k2) + 15 + len(k3),
                  "PUT over a tombstone adds only the value's bytes")


def stats_agree(ctx):
    """REQ-F1-OBS-003: STATS, admin stats and gauges agree with each other and with the grader."""
    with ctx.connect() as c:
        time.sleep(2.0)
        before = c.stats()
        p = ctx.key("agree/")
        for i in range(10):
            c.put(p + b"%02d" % i, b"v" * (100 + i))
        c.delete(p + b"03")
        c.put(p + b"04", b"w" * 50)
        time.sleep(2.0)
        after = c.stats()
        exp_keys = 9
        exp_bytes = sum(len(p) + 2 + 100 + i for i in range(10)) - (100 + 3) - (104 - 50)
        ctx.check(after["LiveKeys"] - before["LiveKeys"] == exp_keys,
                  f"LiveKeys changed by {after['LiveKeys'] - before['LiveKeys']}, expected {exp_keys}")
        ctx.check(after["UsedBytes"] - before["UsedBytes"] == exp_bytes,
                  f"UsedBytes changed by {after['UsedBytes'] - before['UsedBytes']}, expected {exp_bytes}")
        ctx.check(after["Connections"] == 1, f"STATS Connections {after['Connections']} while the grader holds 1")
        adm = ctx.admin_stats()
        m = ctx.metrics()
        pairs = [("live_keys", "LiveKeys", "keys"), ("used_bytes", "UsedBytes", "bytes"),
                 ("capacity_bytes", "CapacityBytes", None), ("connections", "Connections", "connections")]
        for jkey, skey, gauge in pairs:
            ctx.check(adm.get(jkey) == after[skey], f"admin stats {jkey}={adm.get(jkey)} != STATS {skey}={after[skey]}")
            if gauge:
                v = m.get(ctx.metric_name(gauge))
                ctx.check(v is not None and int(v) == after[skey],
                          f"gauge {ctx.metric_name(gauge)}={v} != STATS {skey}={after[skey]}")
        # Connections that were opened and then closed must leave the gauge (observability.md Section 2: it
        # equals the number of connections the grader holds open, in a quiescent window).
        extra = [ctx.connect() for _ in range(5)]
        up = ctx.wait_until(lambda: c.stats()["Connections"] == 6, timeout=5.0, interval=0.1)
        ctx.check(up, f"STATS Connections {c.stats()['Connections']} while the grader holds 6")
        ok = ctx.wait_until(lambda: (ctx.metrics().get(ctx.metric_name("connections")) or 0) == 6, timeout=5.0)
        ctx.check(ok, f"gauge {ctx.metric_name('connections')} did not reach 6 with 6 connections open")
        for e in extra:
            e.close()
        time.sleep(2.0)  # the quiescent window: 2000 ms after the grader's connections are closed
        n_stats = c.stats()["Connections"]
        v = ctx.metrics().get(ctx.metric_name("connections"))
        n_adm = ctx.admin_stats().get("connections")
        ctx.check(n_stats == 1 and n_adm == 1 and v is not None and int(v) == 1,
                  f"2000 ms after the grader closed 5 of its 6 connections: STATS Connections {n_stats}, admin "
                  f"stats {n_adm}, gauge {v}, expected 1 each")


REQUIRED_TYPES = {"requests_total": "counter", "request_duration_seconds": "histogram", "keys": "gauge",
                  "bytes": "gauge", "connections": "gauge"}


def metrics_presence(ctx):
    """REQ-F1-OBS-001: names, types and label names of the required metrics, and that they move with traffic."""
    m = ctx.metrics()
    ctx.check(not m.errors, f"/metrics is not valid exposition format: {m.errors[:2]}")
    lop, lcode = ctx.params["observability"]["label_op"], ctx.params["observability"]["label_code"]
    req = dict(REQUIRED_TYPES)
    if ctx.hidden["depth"] >= 3:
        req.update({"wal_fsync_duration_seconds": "histogram", "snapshots_total": "counter"})
    for suffix, typ in req.items():
        name = ctx.metric_name(suffix)
        ctx.check(m.types.get(name) == typ, f"metric {name}: TYPE {m.types.get(name)}, expected {typ}")
        if typ == "histogram":
            ctx.check(m.series(name + "_count") and m.series(name + "_sum") and m.series(name + "_bucket"),
                      f"histogram {name} lacks _bucket/_sum/_count series")
        else:
            ctx.check(m.series(name), f"metric {name} has no samples")
    ctx.check(m.label_names(ctx.metric_name("requests_total")) == {lop, lcode},
              f"{ctx.metric_name('requests_total')} labels {m.label_names(ctx.metric_name('requests_total'))}, "
              f"expected {{{lop}, {lcode}}}")
    ctx.check(m.label_names(ctx.metric_name("request_duration_seconds") + "_count") == {lop},
              "request_duration_seconds must be labelled by operation only")
    names = {ls.get(lcode) for ls, _ in m.series(ctx.metric_name("requests_total"))}
    bad = {n for n in names if n not in ctx.schema.status_code}
    ctx.check(not bad, f"{lcode} label values must be status names, found {sorted(bad)}")
    # The metrics have to be the server's real ones, not a fixed text: after some traffic the request
    # counters of exactly those operations and statuses change (increases only, other clients may be active).
    before = _counts(ctx, m)
    k = ctx.key("probe-metrics")
    with ctx.connect() as c:
        ctx.check(c.ping().ok and c.ping().ok, "PING")
        ctx.check(c.get(k).status == "NOT_FOUND", "GET of an absent key")
        ctx.check(c.put(k, b"1").ok, "PUT")
        ctx.check(c.get(k).ok, "GET of the key just written")
    want = {("PING", "OK"): 2, ("GET", "NOT_FOUND"): 1, ("PUT", "OK"): 1, ("GET", "OK"): 1}

    def counters_moved() -> bool:
        now = _counts(ctx, ctx.metrics())
        return all(now.get(key, 0) - before.get(key, 0) >= n for key, n in want.items())

    ctx.check(ctx.wait_until(counters_moved, timeout=5.0, interval=0.25),
              f"{ctx.metric_name('requests_total')} did not increase by {want} (op, status) within 5 s after "
              "the grader's requests were answered")


def _counts(ctx, m: Exposition) -> dict[tuple[str, str], float]:
    lop, lcode = ctx.params["observability"]["label_op"], ctx.params["observability"]["label_code"]
    return {(ls.get(lop), ls.get(lcode)): v for ls, v in m.series(ctx.metric_name("requests_total"))}


def request_counters(ctx):
    """REQ-F1-OBS-003: request counters equal the responses the grader saw (quiescent window)."""
    s = ctx.schema
    time.sleep(2.0)
    before = _counts(ctx, ctx.metrics())
    hist_before = {ls.get(ctx.params["observability"]["label_op"]): v
                   for ls, v in ctx.metrics().series(ctx.metric_name("request_duration_seconds") + "_count")}
    seen: dict[tuple[str, str], int] = {}
    unknown = next(o for o in range(0x7F, 0, -1) if o not in s.message_by_opcode)
    k = ctx.key("count")
    with ctx.raw() as c:
        r = c.hello()
        seen[("HELLO", r.status)] = seen.get(("HELLO", r.status), 0) + 1
        for name, fn in [("PING", c.ping), ("PING", c.ping), ("PING", c.ping),
                         ("GET", lambda: c.get(k)), ("GET", lambda: c.get(k)),
                         ("PUT", lambda: c.put(k, b"1")), ("PUT", lambda: c.put(k, b"2")),
                         ("PUT", lambda: c.put(k, b"3", expected=99)), ("STATS", c.stats),
                         ("DELETE", lambda: c.delete(k)), ("DELETE", lambda: c.delete(k))]:
            r = fn()
            seen[(name, r.status)] = seen.get((name, r.status), 0) + 1
        c.send(s.frame(s.opcode["GET"], 9001, b"\x00"))
        r = c.recv_response()
        seen[("GET", r.status)] = seen.get(("GET", r.status), 0) + 1
        c.send(s.frame(unknown, 9002, b""))
        r = c.recv_response()
        seen[("UNKNOWN", r.status)] = seen.get(("UNKNOWN", r.status), 0) + 1
    time.sleep(2.5)
    m = ctx.metrics()
    after = _counts(ctx, m)
    for key, n in seen.items():
        delta = after.get(key, 0) - before.get(key, 0)
        ctx.check(delta == n, f"requests_total{{op={key[0]}, code={key[1]}}} grew by {delta}, the grader saw {n}")
    for key in set(after) | set(before):
        if key not in seen:
            delta = after.get(key, 0) - before.get(key, 0)
            ctx.check(delta == 0, f"requests_total{{op={key[0]}, code={key[1]}}} grew by {delta} without such responses")
    lop = ctx.params["observability"]["label_op"]
    hist_after = {ls.get(lop): v for ls, v in m.series(ctx.metric_name("request_duration_seconds") + "_count")}
    for op in {k_[0] for k_ in seen}:
        want = sum(n for (o, _), n in seen.items() if o == op)
        got = hist_after.get(op, 0) - hist_before.get(op, 0)
        ctx.check(got == want, f"request_duration_seconds_count{{op={op}}} grew by {got}, expected {want}")


def readiness(ctx):
    """REQ-F1-OBS-002 (serving side): /readyz and /healthz answer 200 while serving."""
    for path in ("/readyz", "/healthz"):
        st, _ = ctx.http("admin", path)
        ctx.check(st == 200, f"GET {path} returned {st} while the server is serving")
    with ctx.connect() as c:
        ctx.check(c.ping().ok, "PING while ready")


def expiry_accounting(ctx):
    """REQ-F1-RES-001 s2 with expiries: expired values stop counting within 1000 ms (kvp.md 1.7), in the
    NO_SPACE decision as well as in STATS (fresh deployment, capacity 64 KiB)."""
    cap = 64 << 10
    ctx.redeploy(capacity_bytes=cap)
    p = ctx.key("expacct/")
    with ctx.connect() as c:
        before = c.stats()
        # A TTL long enough that no key expires before the STATS below even when every PUT waits for
        # an fsync on a slow volume (D3 and deeper); the server may release expired bytes at once.
        for i in range(20):
            c.put(p + b"%02d" % i, b"e" * 1000, ttl_ms=3000)
        mid = c.stats()
        ctx.check(mid["UsedBytes"] - before["UsedBytes"] == 20 * (len(p) + 2 + 1000), "UsedBytes after 20 PUTs")
        filler = p + b"fill"
        ctx.check(c.put(filler, b"f" * (cap - mid["UsedBytes"] - len(filler))).ok, "PUT filling the capacity")
        time.sleep(3.0 + 1.0 + 0.3)
        # No STATS first: a PUT's capacity check must already leave out the expired values.
        big = p + b"big"
        r = c.put(big, b"g" * (20 * 1000 - len(big)))
        ctx.check(r.ok, f"1.3 s after 20 x 1000 value bytes expired, a PUT that fits only without them "
                        f"answered {r.status}")
        after = c.stats()
        ctx.check(after["UsedBytes"] == cap,
                  f"UsedBytes {after['UsedBytes']}, expected {cap}: expired values must not count, "
                  "their keys still do")
        ctx.check(after["LiveKeys"] == before["LiveKeys"] + 2, "LiveKeys after expiry")
