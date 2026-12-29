# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""E2E suite: concurrent behavior of the whole service (RDT layer 1)."""

from __future__ import annotations

import json
import random
import threading
import time

from cbtools.grader.context import Inconclusive


def linearizability(ctx):
    """REQ-F1-SEM-001, API-003: concurrent pipelined history checked with idcheck (kv-versioned)."""
    dur = "20s" if ctx.quick else "120s"
    hist = ctx.out / "history.jsonl"
    # Calibrated in P1a: 64 connections x 2 in flight, rate-limited so that the
    # checker stays fast (~600k operations in 120 s) while races still show up.
    p = ctx.tool(["idload", "history", "--kvp", ctx.kvp_json(), "--endpoints", ctx.endpoints_file(),
                  "--keys", "500", "--zipf", "0.7", "--connections", "64", "--depth", "2", "--rate", "5000",
                  "--duration", dur, "--seed", str(ctx.seed), "--key-prefix", ctx.key("lin/").decode(),
                  "--value-bytes", "64", "--out", str(hist)], timeout=600)
    if p.returncode != 0:
        ctx.fail(f"idload history failed: {p.stderr[-300:]}")
    summary = json.loads(p.stdout)
    counts = summary["counts"]
    ctx.note("history_counts", counts)
    unexpected = {k: v for k, v in counts.items() if k.startswith("unexpected:")}
    ctx.check(not unexpected, f"unexpected statuses in the history: {unexpected}")
    ok = counts.get("ok", 0)
    # Non-empty precondition: a server that answers nothing correctly cannot pass vacuously.
    ctx.check(ok >= (50_000 if ctx.quick else 300_000), f"only {ok} operations completed; the history is too thin")
    ctx.check(counts.get("info", 0) <= max(10, ok // 1000),
              f"{counts.get('info', 0)} operations timed out or lost their connection")
    for timeout in ("300s", "3000s"):
        c = ctx.tool(["idcheck", "linearizability", "--model", "kv-versioned", "--history", str(hist),
                      "--timeout", timeout, "--viz", str(ctx.out / "violation.html")], timeout=3600,
                     mem_limit=16 << 30)
        if c.returncode != 0:
            raise Inconclusive(f"idcheck did not finish (exit {c.returncode}): {c.stderr[-200:]}")
        res = json.loads(c.stdout)
        ctx.note(f"idcheck_{timeout}", res)
        if res["result"] == "Ok":
            return
        if res["result"] == "Illegal":
            ctx.fail(f"history of {res['operations']} operations is not linearizable (see violation.html)")
    raise Inconclusive("linearizability checker returned Unknown even with a 10x time limit")


def scan_concurrent(ctx):
    """REQ-F1-SEM-004 s1, SEM-009 s1/s2 under concurrent writes to other keys."""
    rng = random.Random(ctx.seed)
    p = ctx.key("cscan/")
    stable = [p + b"%05d-s" % i for i in range(0, 3000, 3)]
    dead = [p + b"%05d-d" % i for i in range(1, 3000, 3)]
    churn = [p + b"%05d-c" % i for i in range(2, 3000, 3)]
    expect: dict[bytes, tuple[int, bytes]] = {}
    with ctx.connect() as c:
        reqs = []
        for k in stable:
            reqs.append(("PUT", {"Key": k, "Value": b"S" + k}, ()))
        for k in dead:
            reqs.append(("PUT", {"Key": k, "Value": b"D"}, ()))
        for k in churn[::2]:
            reqs.append(("PUT", {"Key": k, "Value": b"C"}, ()))
        for i in range(0, len(reqs), 100):
            c.pipeline(reqs[i:i + 100])
        for i in range(0, len(dead), 100):
            c.pipeline([("DELETE", {"Key": k}, ()) for k in dead[i:i + 100]])
        for i in range(0, len(stable), 100):
            for k, r in zip(stable[i:i + 100], c.pipeline([("GET", {"Key": k}, ()) for k in stable[i:i + 100]])):
                expect[k] = (r["Version"], r["Value"])
    stop = threading.Event()
    errors: list[str] = []

    def writer(seed: int) -> None:
        wr = random.Random(seed)
        try:
            with ctx.connect() as w:
                while not stop.is_set():
                    batch = []
                    for _ in range(20):
                        k = wr.choice(churn)
                        batch.append(("DELETE", {"Key": k}, ()) if wr.random() < 0.4 else
                                     ("PUT", {"Key": k, "Value": b"C%d" % wr.randrange(1 << 30)}, ()))
                    w.pipeline(batch)
        except Exception as e:  # noqa: BLE001
            errors.append(f"writer: {e}")

    threads = [threading.Thread(target=writer, args=(rng.randrange(1 << 30),)) for _ in range(4)]
    for t in threads:
        t.start()
    try:
        scans = 0
        with ctx.connect() as sc:
            deadline = time.monotonic() + (10 if ctx.quick else 30)
            while time.monotonic() < deadline:
                limit = rng.choice([1, 7, 50, 333, 1000])
                ents, pages = sc.scan_all(p, p + b"\xff", limit)
                ctx.check(all(pg.ok for pg in pages), f"SCAN during writes: {[pg.status for pg in pages if not pg.ok][:1]}")
                keys = [e["Key"] for e in ents]
                ctx.check(all(a < b for a, b in zip(keys, keys[1:])),
                          f"SCAN (Limit {limit}) returned keys out of order or twice")
                got = {e["Key"]: e for e in ents}
                missing = [k for k in stable if k not in got]
                ctx.check(not missing, f"SCAN (Limit {limit}) missed {len(missing)} stable keys, e.g. {missing[:2]}")
                for k in stable:
                    ctx.check((got[k]["Version"], got[k]["Value"]) == expect[k], f"stable key {k!r} has a wrong version/value")
                ghosts = [k for k in dead if k in got]
                ctx.check(not ghosts, f"SCAN (Limit {limit}) returned {len(ghosts)} keys deleted before it started")
                scans += 1
        ctx.note("scans", scans)
    finally:
        stop.set()
        for t in threads:
            t.join()
    ctx.check(not errors, errors[0] if errors else "")


def pipelining(ctx):
    """REQ-F1-API-003: 128 requests in flight per connection, each answered once with its RequestId."""
    p = ctx.key("pipe128/")
    conns = [ctx.connect() for _ in range(8)]
    try:
        for ci, c in enumerate(conns):
            c.put(p + b"pre%d" % ci, b"pre")
        results: list[str] = []

        def run(ci: int) -> None:
            c = conns[ci]
            reqs = []
            for i in range(128):
                if i % 2:
                    reqs.append(("PUT", {"Key": p + b"%d-%d" % (ci, i), "Value": b"v%d" % i}, ()))
                else:
                    reqs.append(("GET", {"Key": p + b"pre%d" % ci}, ()))
            try:
                out = c.pipeline(reqs, timeout=20)
            except Exception as e:  # noqa: BLE001
                results.append(f"connection {ci}: {type(e).__name__}: {e}")
                return
            for i, r in enumerate(out):
                want = "OK"
                if r.status != want:
                    results.append(f"connection {ci} request {i}: {r.status}")
                    return
                if i % 2 and r["Version"] != 1:
                    results.append(f"connection {ci} PUT {i}: Version {r['Version']}")
                    return
                if not i % 2 and r["Value"] != b"pre":
                    results.append(f"connection {ci} GET {i}: wrong value")
                    return

        ts = [threading.Thread(target=run, args=(i,)) for i in range(len(conns))]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        ctx.check(not results, results[0] if results else "")
    finally:
        for c in conns:
            c.close()
