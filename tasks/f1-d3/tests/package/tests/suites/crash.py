# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Crash recovery: kills, power loss, torn writes, a full disk, failing fsync, corrupted files, crashes during
snapshots.

Faults come from the grader's fault volume (idfs) and the node agent; see FAQ-08 for what a power loss does.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, wait
from itertools import product
import json
import random
import subprocess
import threading
import time

from native_grader.context import Inconclusive
from _common import now_ms, no_restarts
from _key_history import RETENTION_S, Op, describe, explained


def _admin(ctx, path: str, method: str = "GET", timeout: float = 120):
    """The status and the body of the answer, decoded if it is JSON."""
    st, body = ctx.http("admin", ctx.params["admin"]["prefix"] + path, method=method, timeout=timeout)
    try:
        return st, json.loads(body)
    except ValueError:
        return st, body


def snapshot_index(report) -> int:
    """That of an answer to POST /snapshot or of the admin stats, or -1 if there is none."""
    index = report.get("snapshot_index") if isinstance(report, dict) else None
    return index if type(index) is int else -1


def post_snapshot(ctx, what: str, timeout: float = 120.0, before_each=lambda: None):
    """POST /snapshot until it is answered with something other than 409 (a snapshot already in progress, which a
    server may have started by itself). Returns the status and the body of that answer. 409 for the whole of
    `timeout` is Inconclusive: the request itself was never judged. before_each() is called before every request."""
    t0 = time.monotonic()
    while True:
        before_each()
        st, body = _admin(ctx, "/snapshot", "POST")
        if st != 409:
            return st, body
        if time.monotonic() - t0 > timeout:
            raise Inconclusive(f"{what}: POST snapshot answered 409 (a snapshot in progress) for {timeout:.0f} s")
        time.sleep(0.5)


def quiet_volume(ctx, timeout: float = 10.0) -> None:
    """Wait until the server has not written for 0.5 s: a fault on the volume then meets the next request, and not
    what the server does in the background."""
    counts: list[tuple] = []

    def unchanged() -> bool:
        stats = ctx.fs("GET", "/stats")
        counts.append((stats["writes"], stats["fsyncs"]))
        return counts[-1:] == counts[-2:-1]

    ctx.wait_until(unchanged, timeout=timeout, interval=0.5)


def _expect(ctx, c, expected: dict[bytes, tuple[int, bytes] | None], what: str) -> None:
    """Every key holds exactly what was acknowledged (None = not live)."""
    keys = list(expected)
    for i in range(0, len(keys), 100):
        batch = keys[i:i + 100]
        for k, r in zip(batch, c.pipeline([("GET", {"Key": k}, ()) for k in batch], timeout=60)):
            want = expected[k]
            if want is None:
                ctx.check(r.status == "NOT_FOUND", f"{what}: deleted key {k!r} is back ({r.status})")
            else:
                ctx.check(r.ok, f"{what}: acknowledged key {k!r} is missing ({r.status})")
                ctx.check((r["Version"], r["Value"]) == want,
                          f"{what}: key {k!r} has version {r['Version']} and a value of {len(r['Value'])} bytes, "
                          f"acknowledged version {want[0]}")


def single_write_crash(ctx):
    """REQ-F1-DUR-001, REC-001: one acknowledged write survives SIGKILL, and a power loss."""
    for mode in ("kill", "power"):
        k = ctx.key(f"one-{mode}")
        with ctx.connect() as c:
            r = c.put(k, b"durable-" + mode.encode())
            ctx.check(r.ok, f"PUT before the {mode}: {r.status}")
        if mode == "kill":
            ctx.kill_all()
        else:
            ctx.power_loss()
        ctx.restart()
        with ctx.connect() as c:
            r = c.get(k)
            ctx.check(r.ok and r["Value"] == b"durable-" + mode.encode() and r["Version"] == 1,
                      f"after a {mode} the acknowledged write is gone ({r.status})")


def snapshot_restart(ctx):
    """REQ-F1-REC-001, SEM-006, SEM-007, SEM-010: state, tombstones, TTLs and a scan cursor survive a snapshot
    plus a crash."""
    p = ctx.key("snap/")
    exp: dict[bytes, tuple[int, bytes] | None] = {}
    with ctx.connect() as c:
        for i in range(400):
            k = p + b"%03d" % i
            c.put(k, b"v%d" % i)
            exp[k] = (1, b"v%d" % i)
        first_delete = time.monotonic()
        for i in range(0, 400, 5):
            k = p + b"%03d" % i
            ctx.check(c.delete(k)["Version"] == 2, "DELETE version")
            exp[k] = None
        c.put(p + b"short", b"s", ttl_ms=4000)
        t_short = time.monotonic()
        c.put(p + b"long", b"l", ttl_ms=600000)
    st, body = post_snapshot(ctx, "snapshot_restart")
    ctx.check(st == 200, f"POST snapshot returned {st}")
    with ctx.connect() as c:
        for i in range(400, 450):
            k = p + b"%03d" % i
            c.put(k, b"w")
            exp[k] = (1, b"w")
        ctx.check(c.put(p + b"001", b"updated")["Version"] == 2, "PUT version")
        exp[p + b"001"] = (2, b"updated")
        page = c.scan(p + b"0", p + b":", 100)  # the numbered keys, without the two TTL keys
        ctx.check(page.ok and page["NextCursor"], f"the first page of a longer SCAN: {page.status}, no NextCursor")
    ctx.kill_all()
    ctx.restart()
    with ctx.connect() as c:
        _finish_scan(ctx, c, p + b"0", p + b":", page, exp)
        _expect(ctx, c, exp, "after snapshot + crash")
        r = c.put(p + b"000", b"again")
        # The DELETE of 000 was the first in the loop. Reclamation is
        # possible if 60 s elapsed by the time the new PUT completed.
        versions = {3, 1} if time.monotonic() >= first_delete + RETENTION_S else {3}
        ctx.check(r.ok and r["Version"] in versions,
                  f"PUT on a tombstone after restart: version {r.fields}, expected one of {versions}")
        ctx.check(c.get(p + b"long").ok, "a key with a long TTL disappeared across the restart")
        left = t_short + 4.0 - time.monotonic()
        if left > 0.2:
            ctx.check(c.get(p + b"short").ok, "a TTL key expired early across the restart")
        time.sleep(max(0.0, t_short + 4.0 + 0.15 - time.monotonic()))
        ctx.check(c.get(p + b"short").status == "NOT_FOUND",
                  "a TTL key outlived its expiry across the restart (expiry must use the original PUT time)")


def _finish_scan(ctx, c, start: bytes, end: bytes, page, exp: dict[bytes, tuple[int, bytes] | None]) -> None:
    """Continue a SCAN from a page that was read before a restart: together the pages hold every live key once."""
    got, cursor = list(page["Entries"]), page["NextCursor"]
    while cursor and len(got) <= len(exp):
        r = c.scan(start, end, 100, cursor)
        ctx.check(r.ok, f"REQ-F1-SEM-010: SCAN with a NextCursor from before the restart answered {r.status}")
        ctx.check(r["Entries"] or not r["NextCursor"], "an empty SCAN page carries a NextCursor")
        got += r["Entries"]
        cursor = r["NextCursor"]
    ctx.check([(e["Key"], (e["Version"], e["Value"])) for e in got]
              == sorted((k, v) for k, v in exp.items() if v is not None),
              f"REQ-F1-SEM-010: the pages of a SCAN continued after the restart hold {len(got)} entries that are not "
              "exactly the live keys with their acknowledged versions and values")


def snapshot_endpoint(ctx):
    """REQ-F1-SNP-004 (fresh deployment): POST snapshot persists (survives a power loss right after the 200),
    counts, and covers acknowledged writes. REQ-F1-OBS-001: the fsync histogram counts the fsyncs of the writes."""
    n = 0
    fsyncs0, observed0 = ctx.fs("GET", "/stats")["fsyncs"], _fsyncs_observed(ctx)
    with ctx.connect() as c:
        for i in range(300):
            ctx.check(c.put(ctx.key(b"se%d" % i), b"x" * 100).ok, "PUT")
            n += 1
    # One PUT at a time, so a server that relies on fsync issues one for each of them. A log opened with
    # O_DSYNC needs none, and then there is nothing to count.
    fsyncs = ctx.fs("GET", "/stats")["fsyncs"] - fsyncs0
    ctx.note("fsyncs_during_puts", fsyncs)
    if fsyncs >= n:
        ctx.check(ctx.wait_until(lambda: _fsyncs_observed(ctx) - observed0 >= n, timeout=5),
                  f"REQ-F1-OBS-001: {n} PUTs were acknowledged one at a time with {fsyncs} fsyncs, but the fsync "
                  f"histogram counted {_fsyncs_observed(ctx) - observed0:.0f}")
    m0 = ctx.metrics().get(ctx.metric_name("snapshots_total")) or 0
    st, body = post_snapshot(ctx, "snapshot_endpoint")
    ctx.check(st == 200, f"POST snapshot returned {st}")
    ctx.check(snapshot_index(body) >= n, f"snapshot_index {body} is below the {n} acknowledged writes")
    # The counter is read right after the 200: it has to include the snapshot that answer reports (SNP-004).
    m1 = ctx.metrics().get(ctx.metric_name("snapshots_total")) or 0
    ctx.check(m1 >= m0 + 1, f"snapshots_total went from {m0} to {m1}")
    stats = ctx.admin_stats()
    ctx.check(snapshot_index(stats) >= n, f"snapshot_index in the admin stats {stats} is below the {n} acknowledged "
                                          "writes")
    ctx.check(isinstance(stats.get("wal_bytes"), int), "admin stats lacks wal_bytes")
    # "Persisted" is the power-loss model of FAQ-08: cut the power right after a 200, with nothing else
    # happening in between. The server must start again, and the snapshot and the data must be there.
    with ctx.connect() as c:
        for i in range(n, n + 20):
            ctx.check(c.put(ctx.key(b"se%d" % i), b"x" * 100).ok, "PUT")
    n2 = n + 20
    st, body = post_snapshot(ctx, "snapshot_endpoint (second snapshot)")
    ctx.check(st == 200, f"second POST snapshot returned {st}")
    ctx.check(snapshot_index(body) >= n2, f"snapshot_index {body} is below the {n2} acknowledged writes")
    ctx.note("power_loss_after_snapshot", ctx.power_loss())
    ctx.restart(timeout=120)
    with ctx.connect() as c:
        for i in range(n2):
            r = c.get(ctx.key(b"se%d" % i))
            ctx.check(r.ok and r["Value"] == b"x" * 100,
                      f"after a power loss right after the snapshot was answered 200, key {i} answered {r.status}")
    stats = ctx.admin_stats()
    ctx.check(snapshot_index(stats) >= n2,
              f"after the power loss snapshot_index in the admin stats {stats} is below the {n2} writes covered by the "
              "snapshot that was answered 200")


def _fsyncs_observed(ctx) -> float:
    return ctx.metrics().get(ctx.metric_name("wal_fsync_duration_seconds_count")) or 0


def check_progress(ctx, counts):
    """idload history counts every invocation once. The final read pass is reported separately."""
    totals = [counts.get(outcome, 0) for outcome in ("ok", "fail", "info")]
    if not all(type(n) is int and n >= 0 for n in totals):
        raise Inconclusive("invalid idload history counts")
    # 'ok' includes OK, NOT_FOUND and VERSION_MISMATCH. 'info' also
    # includes requests in flight on a connection lost during a restart.
    answered, offered = totals[0], sum(totals)
    ctx.note("history_progress", {"offered": offered, "answered": answered})
    ctx.check(offered > 0 and answered * 12 >= offered,
              f"only {answered} of {offered} offered operations received a qualifying reply (minimum 1/12)")


class _History:
    """idload history in the background, with a final read of every key."""

    def __init__(self, ctx, *, keys: int, conns: int, depth: int, rate: int, seconds: float, mix: str,
                 tag: str = "h"):
        self.ctx = ctx
        self.path = ctx.out / f"{tag}.jsonl"
        args = ["history", "--kvp", ctx.kvp_json(), "--endpoints", ctx.endpoints_file(),
                "--connections", str(conns), "--depth", str(depth), "--op-timeout", "3s",
                "--keys", str(keys), "--zipf", "0.7", "--rate", str(rate), "--duration", f"{seconds}s",
                "--seed", str(ctx.seed), "--key-prefix", ctx.key(tag + "/").decode(), "--mix", mix,
                "--final-read", "--out", str(self.path)]
        self.proc = subprocess.Popen(["taskset", "-c", ctx.grader_cpus, str(ctx.tools_bin / "idload"), *args],
                                     stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.t0 = time.monotonic()

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> None:
        if self.proc.poll() is None:  # the test ended early: its load must not run on into the next test
            self.proc.kill()
            self.proc.communicate()

    def finish(self) -> None:
        out, err = self.proc.communicate(timeout=900)
        self.ctx.check(self.proc.returncode == 0, f"idload history failed: {err[-300:]}")
        counts = json.loads(out)["counts"]
        self.ctx.note("history_counts", counts)
        bad = {k: v for k, v in counts.items() if k.startswith("unexpected:")}
        self.ctx.check(not bad, f"unexpected statuses: {bad}")
        check_progress(self.ctx, counts)
        self.ctx.check(counts.get("final_reads", 0) > 0, "the final read pass read nothing")
        for timeout in ("300s", "3000s"):
            c = self.ctx.tool(["idcheck", "linearizability", "--model", "kv-versioned", "--history", str(self.path),
                               "--timeout", timeout, "--viz", str(self.ctx.out / "violation.html")], timeout=3600,
                              mem_limit=16 << 30)
            if c.returncode != 0:
                raise Inconclusive(f"idcheck did not finish: {c.stderr[-200:]}")
            res = json.loads(c.stdout)
            self.ctx.note(f"idcheck_{timeout}", res)
            if res["result"] == "Ok":
                return
            if res["result"] == "Illegal":
                self.ctx.fail(f"the history across crashes is not linearizable ({res['operations']} operations, "
                              f"{res['info_ops']} indefinite); an acknowledged write was lost or a lost write was observed")
        raise Inconclusive("linearizability checker returned Unknown even with a 10x time limit")


def crash_history(ctx):
    """REQ-F1-REC-001, DUR-001, DUR-002, SNP-003: crashes of every kind under concurrent load."""
    rng = random.Random(ctx.seed)
    seconds = 40 if ctx.quick else 120
    with _History(ctx, keys=300, conns=16, depth=2, rate=2000, seconds=seconds,
                  mix="get=0.3,put=0.35,cas=0.15,del=0.1,cdel=0.1") as h:
        faults = ["kill", "drop", "torn", "snapshot+torn", "drop", "torn"]
        gap = seconds / (len(faults) + 1)
        done, hits = [], []
        for i, f in enumerate(faults):
            target = h.t0 + gap * (i + 1) + rng.uniform(-gap / 4, gap / 4)
            time.sleep(max(0.0, target - time.monotonic()))
            if h.proc.poll() is not None:
                break
            if f.startswith("snapshot"):
                threading.Thread(target=lambda: _admin(ctx, "/snapshot", "POST", timeout=30), daemon=True).start()
                time.sleep(rng.uniform(0.0, 0.5))
            if f == "kill":
                ctx.kill_all()
            else:
                # The cut comes right before the nth fsync from now, so what was written since the last one
                # is lost or torn; at a random moment there is usually nothing unsynced (sync=always).
                # Without a hit in 5 s the power is cut anyway.
                r = ctx.power_loss_before("fsync", nth=rng.randint(1, 100), torn=f.endswith("torn"), timeout=5)
                hits.append(r["armed_hit"])
            ctx.restart(timeout=90)
            done.append(f)
        ctx.note("faults", done)
        ctx.note("armed_hits", hits)
        h.finish()


def torn_power_loss(ctx):
    """REQ-F1-DUR-001, REC-001, DEP-002: power cut right before an fsync in a write-heavy load, tearing what was written."""
    rng = random.Random(ctx.seed)
    with _History(ctx, keys=200, conns=32, depth=4, rate=5000, seconds=12,
                  mix="get=0.1,put=0.6,cas=0.2,del=0.1", tag="torn") as h:
        time.sleep(max(0.0, h.t0 + rng.uniform(2.0, 5.0) - time.monotonic()))
        # The nth fsync from now, whatever file it is for: data written since the last one is torn.
        ctx.note("power_loss", ctx.power_loss_before("fsync", nth=rng.randint(1, 200), torn=True, timeout=5))
        ctx.restart(timeout=90)
        h.finish()


def disk_full(ctx):
    """REQ-F1-DUR-003: NO_SPACE when writes cannot be made durable; reads keep working; recovery without restart."""
    since = now_ms()
    big = b"\x42" * (1 << 20)
    exp: dict[bytes, tuple[int, bytes] | None] = {}
    with ctx.connect() as c:
        for i in range(20):
            k = ctx.key(b"pre%02d" % i)
            ctx.check(c.put(k, big).ok, "PUT before the disk fills")
            exp[k] = (1, big)
        ctx.fs("POST", "/fill", {"bytes": -1})
        seen_nospace = 0
        for i in range(700):
            k = ctx.key(b"full%03d" % i)
            r = c.put(k, big)
            ctx.check(r.status in ("OK", "NO_SPACE"), f"PUT on a full disk answered {r.status}")
            if r.ok:
                exp[k] = (1, big)
            else:
                exp[k] = None  # NO_SPACE is definite: the refused PUT had no effect
                seen_nospace += 1
                if seen_nospace >= 20:
                    break
        ctx.note("acknowledged_on_full_disk", sum(1 for k, v in exp.items() if b"full" in k and v))
        # A server may keep accepting writes into space it reserved beforehand (FAQ-10), so no refusal is
        # required; what must hold is that reads and STATS work while the volume is full (below) and that
        # PUT and DELETE succeed within 10 s of the space being released (after the release).
        ctx.note("nospace_answers", seen_nospace)
        r = c.delete(ctx.key(b"pre00"))
        ctx.check(r.status in ("OK", "NO_SPACE"), f"DELETE on a full disk answered {r.status}")
        if r.ok:
            exp[ctx.key(b"pre00")] = None
        _expect(ctx, c, exp, "reads while the disk is full")
        ctx.check(c.stats().ok and c.scan(ctx.key(b"pre"), b"", 5).ok, "STATS/SCAN while the disk is full")
        ctx.fs("POST", "/fill", {"bytes": 0})
        t0 = time.monotonic()
        k = ctx.key(b"after")
        while True:
            r = c.put(k, big)
            if r.ok:
                break
            ctx.check(r.status == "NO_SPACE", f"PUT after space was freed answered {r.status}")
            ctx.check(time.monotonic() - t0 < 10.0, "writes did not resume within 10000 ms after space was freed")
            time.sleep(0.25)
        ctx.note("resume_ms", round(1000 * (time.monotonic() - t0)))
        exp[k] = (1, big)
        # DELETE must work again within the same 10 s (the clock started when the space was released).
        dk = ctx.key(b"pre01")
        while True:
            r = c.delete(dk)
            if r.ok:
                break
            ctx.check(r.status == "NO_SPACE", f"DELETE after space was freed answered {r.status}")
            ctx.check(time.monotonic() - t0 < 10.0, "DELETE did not succeed within 10000 ms after space was freed")
            time.sleep(0.25)
        exp[dk] = None
        for i in range(100):  # sustained writes, not just one that fit into leftover space
            kk = ctx.key(b"after%03d" % i)
            r = c.put(kk, big)
            ctx.check(r.ok, f"PUT {i} of 100 after space was freed: {r.status}")
            exp[kk] = (1, big)
        _expect(ctx, c, exp, "after the disk has space again")
    no_restarts(ctx, since, "while the disk was full")


def fsync_eio(ctx):
    """REQ-F1-DUR-004, DUR-001, DUR-002: a write whose fsync failed is never acknowledged (checked by a later power loss).

    While every fsync fails, the grader also writes probe keys one at a time and keeps those answered OK.
    A write answered OK without a successful fsync (or O_SYNC/O_DSYNC write) behind it is not durable
    (DUR-002), so after the power loss every probe that was answered OK must still be there (DUR-001); a
    server that waits until fsync works again and answers later is fine, one that answers at once is not.
    The history of the concurrent load has to be linearizable."""
    with _History(ctx, keys=200, conns=16, depth=4, rate=3000, seconds=16, mix="get=0.1,put=0.6,cas=0.2,del=0.1",
                  tag="eio") as h:
        since = now_ms()
        time.sleep(max(0.0, h.t0 + 4.0 - time.monotonic()))
        ctx.fs("POST", "/eio", {"op": "fsync", "path_substr": "", "duration_ms": 3000})
        t_eio = time.monotonic()
        acked: dict[bytes, bytes] = {}
        sent = 0
        try:
            with ctx.connect(timeout=1.0) as pc:
                while time.monotonic() - t_eio < 3.0:
                    k, v = ctx.key(b"eio-probe%04d" % sent), b"probe-%d" % sent
                    sent += 1
                    if pc.put(k, v).ok:
                        acked[k] = v
        except Exception:  # noqa: BLE001 - the server may block the write, close the connection or exit
            pass
        ctx.note("probe_writes_sent", sent)
        ctx.note("probe_writes_acknowledged", len(acked))
        time.sleep(max(0.0, t_eio + 3.5 - time.monotonic()))
        exits = ctx.exits_since(since)
        ctx.note("exits_after_eio", exits)
        if exits:
            ctx.restart(timeout=90)
        time.sleep(max(0.0, h.t0 + 11.0 - time.monotonic()))
        ctx.power_loss()
        ctx.restart(timeout=90)
        with ctx.connect() as c:
            for k, v in acked.items():
                r = c.get(k)
                ctx.check(r.ok and r["Value"] == v,
                          f"a PUT answered OK while every fsync failed is gone after the power loss ({r.status}): "
                          "the server acknowledged a write before it was durable")
        h.finish()


def fsync_eio_exit(ctx):
    """REQ-F1-DUR-005 (SHOULD): a failed fsync makes the server exit with code 4."""
    since = now_ms()
    with ctx.connect() as c:
        ctx.fs("POST", "/eio", {"op": "fsync", "path_substr": "", "duration_ms": 2000})
        for i in range(20):
            try:
                c.put(ctx.key(b"e%d" % i), b"x")
            except Exception:  # noqa: BLE001 - the server may be exiting
                break
    time.sleep(2.5)
    exits = ctx.exits_since(since)
    if not exits:
        # REQ-F1-DUR-005 sets no deadline for the exit and is a SHOULD: no exit within the wait is not a failure
        # of this test, and not a pass either.
        raise Inconclusive("no server process exited within 2.5 s of the failed fsyncs (DUR-005 sets no deadline)")
    ctx.check(exits[0]["detail"] == "exit_code=4", f"after a failed fsync the server exited with {exits[0]['detail']}, "
                                                    "expected exit code 4")
    ctx.restart(timeout=90)


def corruption(ctx):
    """REQ-F1-REC-004: after a bit flips in stopped data files, refuse to start (exit 3 + event) or serve exactly the
    acknowledged data. The bit is one of the last 4 KiB written (the log records after the snapshot, which recovery
    must replay, whatever the file format), then, on a fresh deployment, any bit of the data files, and then one of
    the last write, which was acknowledged and must not pass for a write that a power loss has torn."""
    for i, (where, recent) in enumerate((("recent", 4096), ("anywhere", 0), ("last_write", 16384))):
        if i:
            ctx.redeploy()
        _flip_one_bit(ctx, where, recent)


def _flip_one_bit(ctx, where: str, recent: int) -> None:
    exp: dict[bytes, tuple[int, bytes] | None] = {}
    with ctx.connect() as c:
        for i in range(300):
            k = ctx.key(b"c%03d" % i)
            v = bytes([i % 256]) * 2000
            ctx.check(c.put(k, v).ok, "PUT")
            exp[k] = (1, v)
    st, _ = post_snapshot(ctx, "corruption")
    ctx.check(st == 200, f"POST snapshot returned {st}")
    with ctx.connect() as c:
        for i in range(300, 400):
            k = ctx.key(b"c%03d" % i)
            ctx.check(c.put(k, b"wal-only").ok, "PUT")
            exp[k] = (1, b"wal-only")
        if where == "last_write":
            quiet_volume(ctx)
            k, v = ctx.key(b"last"), random.Random(ctx.seed).randbytes(2 * recent)
            ctx.check(c.put(k, v).ok, "PUT")
            exp[k] = (1, v)
    for node, v in ctx.services():
        ctx.cluster.signal(v["name"], "TERM", node=node)
    # A process that is still running would answer from memory and hide the changed byte.
    ctx.check(ctx.wait_until(lambda: all(v["state"] in ("exited", "failed") for _, v in ctx.services()), timeout=10),
              "REQ-F1-OPS-001: a server process was still running, or was restarted, 10 s after SIGTERM")
    ctx.note(f"flipped_{where}", change_a_bit(ctx, recent))
    since = now_ms()
    ctx.restart(wait_ready=False)
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        if ctx.http("admin", "/readyz", timeout=1.0)[0] == 200:
            with ctx.connect() as c:
                _expect(ctx, c, exp, "after a flipped bit")
            ctx.note(f"outcome_{where}", "served exactly the acknowledged data")
            return
        if ctx.exits_since(since):
            # Of several processes, the one that found the damage may exit after another one.
            ctx.wait_until(lambda: "exit_code=3" in _exit_details(ctx, since), timeout=5)
            details = _exit_details(ctx, since)
            ctx.check("exit_code=3" in details,
                      f"after a flipped bit the server exited with {sorted(details)}, not exit code 3")
            ctx.check(any(_names_damage(line) for node, v in ctx.services()
                          for line in ctx.logs(v["name"], node=node.name).splitlines()),
                      "exit code 3 without a corruption_detected event whose file is a string and whose offset is a "
                      "non-negative integer")
            ctx.note(f"outcome_{where}", "refused to start")
            return
        time.sleep(0.2)
    ctx.fail("after a flipped bit the server neither became ready nor exited within 90 s")


def change_a_bit(ctx, recent: int) -> list:
    """Change one bit of the last `recent` bytes that were written, or of any byte in the data files (0). The byte is
    not zero, and if all of the last ones are, because they reserve space, the choice reaches further back."""
    for reach in (recent, 64 * recent, 4096 * recent, 0):
        flipped = ctx.fs("POST", "/flip", {"count": 1, "seed": ctx.seed, "nonzero_only": True,
                                           "recent_bytes": reach})["flipped"]
        if flipped:
            return flipped
    raise Inconclusive("the fault volume found no byte to change")


def _exit_details(ctx, since: int) -> set[str]:
    return {e["detail"] for e in ctx.exits_since(since)}


def _names_damage(line: str) -> bool:
    """Whether a log line is the event of REQ-F1-REC-004 as interfaces/observability.md Section 4 describes it."""
    try:
        ev = json.loads(line)
    except ValueError:
        return False
    return (isinstance(ev, dict) and ev.get("event") == "corruption_detected" and isinstance(ev.get("file"), str)
            and type(ev.get("offset")) is int and ev["offset"] >= 0)


def checkpoint(stats, start_ns, pending):
    """Evidence about a held operation, on the clock shared with the virtual volume."""
    hit, seen, at = (stats.get(name) for name in ("armed_hit", "armed_seen", "armed_at_ns"))
    if (type(hit) is not bool or type(seen) is not int or type(at) is not int
            or (hit and (seen < 1 or at <= 0 or not stats.get("armed_path")))):
        raise Inconclusive("the virtual volume supplied no checkpoint evidence")
    if hit:
        outcome = "held" if pending and start_ns <= at <= time.monotonic_ns() else "outside_window"
    else:
        outcome = "fewer_calls" if seen else "no_matching_call"
    return {"armed_hit": hit, "armed_seen": seen, "armed_at_ns": at, "armed_path": stats.get("armed_path"),
            "window_start_ns": start_ns, "outcome": outcome}


def confirm_cut(point, loss):
    """The operation observed by GET /stats must still be held when POST /crash reaches the volume."""
    fields = ("armed_hit", "armed_at_ns", "armed_seen", "armed_path")
    if point["outcome"] == "held" and any(loss.get("n1", {}).get(k) != point[k] for k in fields):
        raise Inconclusive("the volume did not confirm the held operation at power loss")


def interrupt_snapshot(ctx, op, when, nth, launch=None):
    """Isolate the snapshot until a volume operation is held. Retry a smaller ordinal, then the
    other kinds of publication I/O. A persistent snapshot may need none of them."""
    attempts = []
    target, number = op, nth
    alternatives = [name for name in ("write", "fsync", "rename") if name != op]
    conflicts_since = None
    misses = 0
    while misses < 6:
        quiet_volume(ctx)
        ctx.fs("POST", "/arm", {"op": target, "nth": number, "path_substr": "", "when": when})
        attempt = {"op": target, "nth": number, "when": when}
        attempts.append(attempt)

        def post():
            attempt["sent_ns"] = time.monotonic_ns()
            code, body = _admin(ctx, "/snapshot", "POST")
            attempt.update(status=code, answered_ns=time.monotonic_ns())
            return code, body

        with ThreadPoolExecutor(max_workers=1) as pool:
            job = pool.submit(post)
            cut = False
            try:
                ctx.wait_until(lambda: ctx.fs("GET", "/stats")["armed_hit"] or job.done(),
                               timeout=120, interval=0.005)
                state = ctx.fs("GET", "/stats")
                attempt.update(checkpoint(state, attempt.get("sent_ns", time.monotonic_ns()), not job.done()))
                if not state["armed_hit"]:
                    if not job.done():
                        raise Inconclusive("snapshot neither finished nor reached the volume checkpoint")
                    code, _ = job.result()
                    ctx.fs("POST", "/arm", {"op": "none", "nth": 1, "when": "before"})
                    if code == 409:
                        attempt["outcome"] = "busy"
                        if conflicts_since is None:
                            conflicts_since = time.monotonic()
                        if time.monotonic() - conflicts_since >= 120:
                            raise Inconclusive("a snapshot was already in progress for 120 s")
                        time.sleep(0.5)
                        continue
                    ctx.check(code == 200, f"snapshot before power loss returned {code}")
                    misses += 1
                    if number > 1 and attempt["armed_seen"]:
                        number = 1
                        continue
                    if alternatives:
                        target, number = alternatives.pop(0), 1
                        continue
                    # An already-persistent snapshot can complete without a new file operation.
                if launch and attempt["outcome"] != "outside_window":
                    attempt.update(launch())
                attempt["cut_ns"] = time.monotonic_ns()
                loss = ctx.power_loss(torn=True)
                cut = True
                job.result()
            finally:
                if not cut and not job.done():
                    ctx.power_loss(torn=True)
        confirm_cut(attempt, loss)
        if attempt["outcome"] == "held" and (attempt["answered_ns"] < attempt["cut_ns"] or attempt["status"] == 409):
            attempt["outcome"] = "outside_window"
        if attempt["outcome"] == "outside_window":
            misses += 1
            ctx.restart(timeout=90)
            if not launch or "writers_started" not in attempt:
                continue
            raise Inconclusive("the snapshot ended before the concurrent writes were interrupted")
        return {"armed": f"{when} {op} #{nth}", "attempts": attempts, "armed_hit": attempts[0]["armed_hit"],
                "interrupted": attempt["outcome"] == "held", **loss}
    raise Inconclusive(f"could not interrupt the snapshot {when} {op} #{nth}")


def snapshot_crash(ctx):
    """REQ-F1-SNP-003: a power loss at any moment of a snapshot loses no acknowledged write. Four snapshots on one
    deployment, each cut at another point."""
    rng = random.Random(ctx.seed)
    exp: dict[bytes, tuple[int, bytes] | None] = {}
    v = b"\x5a" * (256 * 1024)
    with ctx.connect() as c:
        for i in range(0, 600, 16):
            batch = [ctx.key(b"s%04d" % j) for j in range(i, i + 16)]
            for k, r in zip(batch, c.pipeline([("PUT", {"Key": k, "Value": v}, ()) for k in batch], timeout=60)):
                ctx.check(r.ok, f"PUT: {r.status}")
                exp[k] = (1, v)
    # Cut power right after the 1st rename (the snapshot made visible: was everything in it synced
    # first?), around the 1st-4th fsync (writing it), and just before the rename.
    points = [("rename", "after"), ("fsync", "after"), ("fsync", "before"), ("rename", "before")]
    cuts = []
    for n, (op, when) in enumerate(points):
        if n:  # something new to write into the next snapshot
            with ctx.connect() as c:
                for k in list(exp)[:16]:
                    r = c.put(k, v)
                    ctx.check(r.ok and r["Version"] == n + 1, f"PUT after recovery: {r.status} {r.fields.get('Version')}")
                    exp[k] = (n + 1, v)
        nth = rng.randint(1, 4) if op == "fsync" else 1
        cuts.append(interrupt_snapshot(ctx, op, when, nth))
        ctx.note("power_losses", cuts)
        ctx.restart(timeout=90)
        point = cuts[-1]["attempts"][-1]
        where = (f"{when} {point['op']} #{point['nth']} of a snapshot" if cuts[-1]["interrupted"]
                 else "after a snapshot with no matching volume operation")
        with ctx.connect() as c:
            _expect(ctx, c, exp, f"after a power loss {where}")


def batch_sigkill(ctx):
    """REQ-F1-DUR-006 s1/s2: sync=batch survives SIGKILL; writes are durable within 1000 ms."""
    ctx.redeploy(sync="batch")
    with _History(ctx, keys=200, conns=16, depth=4, rate=3000, seconds=10, mix="get=0.2,put=0.5,cas=0.2,del=0.1",
                  tag="batch") as h:
        time.sleep(max(0.0, h.t0 + 5.0 - time.monotonic()))
        ctx.kill_all()
        ctx.restart(timeout=90)
        h.finish()
    exp: dict[bytes, tuple[int, bytes] | None] = {}
    with ctx.connect() as c:
        for i in range(100):
            k = ctx.key(b"late%03d" % i)
            ctx.check(c.put(k, b"settled").ok, "PUT")
            exp[k] = (1, b"settled")
    time.sleep(1.5)
    ctx.power_loss()
    ctx.restart(timeout=90)
    with ctx.connect() as c:
        _expect(ctx, c, exp, "1.5 s after the last write, then a power loss (sync=batch)")


HELD_CAPACITY = 1 << 20
HELD_FREE = 100_000                         # bytes that are free before the writes in flight, and the values of ...
HELD_LAST, HELD_REFUSED = 90_000, 50_000    # ... two PUTs that fit one by one, but not together
HELD_S = 2.0                                # how long the clients beside the writes in flight wait for a response


def visible_before_durable(ctx):
    """REQ-F1-DUR-007 and REC-001: no response depends on a write that a power loss can still undo. While an fsync is
    held, four writes are in flight, and other clients send requests whose responses can show them: reads, writes that
    fail because of them, and STATS. Then the power is cut. A server may let these clients wait or answer from the
    state before the writes; every other response needs the writes that are still in effect after the restart."""
    ctx.redeploy(capacity_bytes=HELD_CAPACITY)
    stored = {b"read": b"1" * 100, b"guarded": b"1" * 100, b"removed": b"1" * 100}
    free = HELD_CAPACITY - sum(len(key) + len(value) for key, value in stored.items())
    stored[b"rest"] = bytes(free - len(b"rest") - HELD_FREE)
    writes = [("PUT", b"read", b"2" * 300), ("PUT", b"guarded", b"2" * 500), ("DELETE", b"removed"),
              ("PUT", b"last", bytes(HELD_LAST))]
    beside = [("GET", b"read"), ("SCAN", b"read"), ("PUT", b"guarded", b"3" * 900, 1), ("GET", b"removed"),
              ("DELETE", b"removed"), ("PUT", b"refused", bytes(HELD_REFUSED))]
    histories: dict[bytes, list[Op]] = {key: [] for key in (*stored, b"last", b"refused")}
    with ctx.connect() as c:
        for key, value in stored.items():
            histories[key].append(_ask(ctx, c, "PUT", key, value))
    connections = [ctx.connect(timeout=30) for _ in range(len(writes) + len(beside) + 1)]
    unused = iter(connections)
    quiet_volume(ctx)
    ctx.fs("POST", "/arm", {"op": "fsync", "nth": 1, "path_substr": "", "when": "before"})
    with ThreadPoolExecutor(max_workers=len(connections)) as pool:
        in_flight = [pool.submit(_ask_in_vain, ctx, next(unused), *request) for request in writes]
        # A server whose writes are durable without an fsync answers them, and there is nothing to hold.
        ctx.wait_until(lambda: ctx.fs("GET", "/stats")["armed_hit"] or all(job.done() for job in in_flight),
                       timeout=10, interval=0.01)
        ctx.note("fsync_held", ctx.fs("GET", "/stats")["armed_hit"])
        time.sleep(0.2)     # for the other three writes
        others = [pool.submit(_ask_in_vain, ctx, next(unused), *request) for request in beside]
        stats = pool.submit(_numbers, ctx, next(unused))
        wait([*others, stats], timeout=HELD_S)
        cut = time.monotonic()
        ctx.note("power_loss", ctx.power_loss())
        answers = [job.result() for job in in_flight + others]
        numbers = stats.result()
    for c in connections:
        c.close()
    statuses = [(f"{kind} {key.decode()}", op.status or "none")
                for (kind, key, *_), op in zip(writes + beside, answers)]
    ctx.note("responses_before_the_cut", {"in_flight": dict(statuses[:len(writes)]),
                                          "beside": {**dict(statuses[len(writes):]), "STATS": numbers}})
    ctx.restart(timeout=120)
    with ctx.connect() as c:
        for key in histories:
            histories[key].append(_ask(ctx, c, "GET", key))
    refused = []
    for (_, key, *_), op in zip(writes + beside, answers):
        if op.status == "NO_SPACE":
            refused.append(len(key) + len(op.value))
        elif op.status:
            histories[key].append(op)
        elif op.kind in ("PUT", "DELETE"):      # a read without a response says nothing
            histories[key].append(op._replace(end=cut))
    judge_visible(ctx, stored, histories, refused, numbers)


def _ask(ctx, c, kind: str, key: bytes, value: bytes = b"", expected: int | None = None) -> Op:
    """Send one request; a SCAN covers just this key."""
    start = time.monotonic()
    r = c.call(kind, {"Key": key, "Value": value, "ExpectedVersion": expected, "Start": key, "End": key + b"\0",
                      "Limit": 1, "Cursor": b""}, () if expected is None else ("CONDITIONAL",))
    status, fields = r.status, r.fields
    if kind == "SCAN" and r.ok:
        status, fields = ("OK", r["Entries"][0]) if r["Entries"] else ("NOT_FOUND", {})
    ctx.check(status in ("OK", "NOT_FOUND", "VERSION_MISMATCH", "NO_SPACE"), f"a {kind} was answered {status}")
    return Op(start, time.monotonic(), kind, status, fields.get("Version", 0), fields.get("Value", value), expected)


def _ask_in_vain(ctx, c, kind: str, key: bytes, value: bytes = b"", expected: int | None = None) -> Op:
    """The same for a connection that may end first: then the result has an empty status."""
    start = time.monotonic()
    try:
        return _ask(ctx, c, kind, key, value, expected)
    except OSError:
        return Op(start, time.monotonic(), kind, "", value=value, expected=expected)


def _numbers(ctx, c) -> tuple[int, int] | None:
    """LiveKeys and UsedBytes, or None if the connection ends first."""
    try:
        r = c.stats()
    except OSError:
        return None
    ctx.check(r.ok, f"STATS was answered {r.status}")
    return r["LiveKeys"], r["UsedBytes"]


def judge_visible(ctx, stored, histories: dict[bytes, list[Op]], refused: list[int],
                  numbers: tuple[int, int] | None) -> None:
    """Every response is possible in a store that executes only the writes that are in effect after the restart, which
    the last GET of each key shows. A PUT that was refused (its bytes are given) and STATS have seen some state on the
    way there, and the writes to different keys may have come in any order."""
    states = {(0, 0)}       # LiveKeys and UsedBytes
    for key, ops in histories.items():
        lasting = survivors(ops)
        ctx.check(lasting is not None, "REQ-F1-DUR-007: the writes that are in effect after the power loss do not "
                                       f"explain the responses about key {key.decode()!r} (times in ms): "
                                       + describe(op if op.status else op._replace(status="no response") for op in ops))
        # What the key counts for at one time or another. The bytes of a deleted key are still used.
        counts = {(1, len(key) + len(op.value)) if op.kind == "PUT" else (0, len(key)) for op in lasting}
        if key not in stored:
            counts.add((0, 0))
        states = {(live + n, used + size) for live, used in states for n, size in counts}
    most = max(used for _, used in states)
    for size in refused:
        ctx.check(most + size > HELD_CAPACITY,
                  f"REQ-F1-DUR-007: a PUT of {size} bytes was answered NO_SPACE, but with the writes in effect after "
                  f"the power loss the store has never used more than {most} of {HELD_CAPACITY} bytes")
    ctx.check(numbers is None or numbers in states,
              f"REQ-F1-DUR-007: STATS answered LiveKeys and UsedBytes {numbers}, which no state of the store with the "
              "writes that are in effect after the power loss has")


def survivors(ops: list[Op]) -> list[Op] | None:
    """The writes of one key that are in effect after the power loss: those that were answered OK, and those without a
    response that it takes to explain all responses. None if nothing explains them."""
    known, unanswered = [op for op in ops if op.status], [op for op in ops if not op.status]
    done = [op for op in known if op.status == "OK" and op.kind in ("PUT", "DELETE")]
    for versions in product(range(len(done) + len(unanswered) + 1), repeat=len(unanswered)):
        lasting = [op._replace(status="OK", version=version) for op, version in zip(unanswered, versions) if version]
        if explained(known + lasting):
            return done + lasting
    return None
