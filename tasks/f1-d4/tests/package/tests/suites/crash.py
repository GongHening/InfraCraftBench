# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Crash-recovery suites (F1-D3 and up): kills, power loss, torn writes, a full
disk, failing fsync, corrupted files, crashes during snapshots.

Faults come from the grader's fault volume (idfs) and node agent; see
FAQ-08 for what a power loss does.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import pathlib
import random
import re
import subprocess
import threading
import time

from native_grader.context import Inconclusive, InfraError
from _common import judge_slo, now_ms, no_restarts, run_load
from _space_error import full_volumes


def _admin(ctx, path: str, method: str = "GET", timeout: float = 120):
    st, body = ctx.http("admin", ctx.params["admin"]["prefix"] + path, method=method, timeout=timeout)
    return st, (json.loads(body) if body[:1] in (b"{", b"[") else body)


def _snapshot_200(ctx, what: str, timeout: float = 120.0):
    """POST /snapshot until it answers something other than 409 (a snapshot already in progress, which a
    server may have started by itself): returns (status, body) of that answer. 409 for the whole of
    `timeout` is Inconclusive: the request itself was never judged."""
    t0 = time.monotonic()
    while True:
        st, body = _admin(ctx, "/snapshot", "POST")
        if st != 409:
            return st, body
        if time.monotonic() - t0 > timeout:
            raise Inconclusive(f"{what}: POST snapshot answered 409 (a snapshot in progress) for {timeout:.0f} s")
        time.sleep(0.5)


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
        # Key 000 is the first delete. The interval from invocation to
        # recreation's reply bounds the maximum possible tombstone age.
        delete_sent = time.monotonic()
        for i in range(0, 400, 5):
            k = p + b"%03d" % i
            ctx.check(c.delete(k)["Version"] == 2, "DELETE version")
            exp[k] = None
        c.put(p + b"short", b"s", ttl_ms=4000)
        t_short = time.monotonic()
        c.put(p + b"long", b"l", ttl_ms=600000)
    st, body = _snapshot_200(ctx, "snapshot_restart")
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
        age = time.monotonic() - delete_sent
        valid = (1, 3) if age >= 60 else (3,)
        ctx.note("recreation", {"max_age_s": age, "version": r.fields.get("Version")})
        ctx.check(r.ok and r["Version"] in valid,
                  f"PUT on a tombstone after restart: version {r.fields}, expected one of {valid}")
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
    counts, and covers acknowledged writes."""
    n = 0
    with ctx.connect() as c:
        for i in range(300):
            ctx.check(c.put(ctx.key(b"se%d" % i), b"x" * 100).ok, "PUT")
            n += 1
    m0 = ctx.metrics().get(ctx.metric_name("snapshots_total")) or 0
    st, body = _snapshot_200(ctx, "snapshot_endpoint")
    ctx.check(st == 200, f"POST snapshot returned {st}")
    ctx.check(isinstance(body, dict) and body.get("snapshot_index", -1) >= n,
              f"snapshot_index {body} is below the {n} acknowledged writes")
    # The counter is read right after the 200: it has to include the snapshot that answer reports (SNP-004).
    m1 = ctx.metrics().get(ctx.metric_name("snapshots_total")) or 0
    ctx.check(m1 >= m0 + 1, f"snapshots_total went from {m0} to {m1}")
    stats = ctx.admin_stats()
    ctx.check(stats.get("snapshot_index", -1) >= n, f"admin stats snapshot_index {stats.get('snapshot_index')}")
    ctx.check(isinstance(stats.get("wal_bytes"), int), "admin stats lacks wal_bytes")
    # "Persisted" is the power-loss model of FAQ-08: cut the power right after a 200, with nothing else
    # happening in between. The server must start again, and the snapshot and the data must be there.
    with ctx.connect() as c:
        for i in range(n, n + 20):
            ctx.check(c.put(ctx.key(b"se%d" % i), b"x" * 100).ok, "PUT")
    n2 = n + 20
    # On a rebound replicated service (F1-D4) snapshots are per member and snapshot_index is that member's
    # (observability card), while the leader can move across the power loss: remember the
    # member that took the snapshot and ask it afterwards, not whichever member leads then.
    snap_node = ctx.bound_node() if ctx.rebind == "leader" else None
    st, body = _snapshot_200(ctx, "snapshot_endpoint (second snapshot)")
    ctx.check(st == 200, f"second POST snapshot returned {st}")
    ctx.check(isinstance(body, dict) and body.get("snapshot_index", -1) >= n2,
              f"snapshot_index {body} is below the {n2} acknowledged writes")
    ctx.note("power_loss_after_snapshot", ctx.power_loss())
    ctx.restart(timeout=120)
    with ctx.connect() as c:
        for i in range(n2):
            r = c.get(ctx.key(b"se%d" % i))
            ctx.check(r.ok and r["Value"] == b"x" * 100,
                      f"after a power loss right after the snapshot was answered 200, key {i} answered {r.status}")
    if snap_node is None:
        stats = ctx.admin_stats()
    else:
        st, raw = _http_at(ctx, snap_node, "admin", ctx.params["admin"]["prefix"] + "/stats")
        ctx.check(st == 200, f"admin stats of {snap_node} (the member that took the snapshot) returned {st}")
        stats = json.loads(raw)
    ctx.check(stats.get("snapshot_index", -1) >= n2,
              f"after the power loss admin stats snapshot_index is {stats.get('snapshot_index')}, below the {n2} "
              "writes covered by the snapshot that was answered 200"
              + (f" (asked {snap_node}, the member that took it)" if snap_node else ""))


def _http_at(ctx, node, service, path, timeout=5.0):
    """GET a path on one named member's service (a rebound test otherwise only reaches the current leader)."""
    import urllib.error
    import urllib.request
    try:
        with urllib.request.urlopen(f"http://{ctx.node_addr(node, service)}{path}", timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except (urllib.error.URLError, OSError) as e:
        return 0, str(e).encode()


class _History:
    """idload history in the background, with a final read of every key.

    On a replicated service (a rebound F1-D4 test) the whole cluster crashes and the leader moves, so
    the history comes from session clients over every node that follow NOT_LEADER, one client per
    connection slot (`idload cluster-history`), and is checked with the kv-session model."""

    def __init__(self, ctx, *, keys: int, conns: int, depth: int, rate: int, seconds: float, mix: str,
                 tag: str = "h"):
        self.ctx = ctx
        self.path = ctx.out / f"{tag}.jsonl"
        common = ["--keys", str(keys), "--zipf", "0.7", "--rate", str(rate), "--duration", f"{seconds}s",
                  "--seed", str(ctx.seed), "--key-prefix", ctx.key(tag + "/").decode(), "--mix", mix,
                  "--final-read", "--out", str(self.path)]
        if ctx.rebind:
            self.model = "kv-session"
            args = ["cluster-history", "--kvp", ctx.kvp_json(), "--endpoints", ctx.endpoints_file(all_nodes=True),
                    "--clients", str(conns * depth), *common]
        else:
            self.model = "kv-versioned"
            args = ["history", "--kvp", ctx.kvp_json(), "--endpoints", ctx.endpoints_file(),
                    "--connections", str(conns), "--depth", str(depth), "--op-timeout", "3s", *common]
        self.proc = subprocess.Popen(["taskset", "-c", ctx.grader_cpus, str(ctx.tools_bin / "idload"), *args],
                                     stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.t0 = time.monotonic()

    def finish(self, min_ok: int) -> None:
        out, err = self.proc.communicate(timeout=900)
        self.ctx.check(self.proc.returncode == 0, f"idload history failed: {err[-300:]}")
        counts = json.loads(out)["counts"]
        self.ctx.note("history_counts", counts)
        bad = {k: v for k, v in counts.items() if k.startswith("unexpected:")}
        self.ctx.check(not bad, f"unexpected statuses: {bad}")
        self.ctx.check(counts.get("ok", 0) >= min_ok, f"only {counts.get('ok', 0)} operations completed")
        self.ctx.check(counts.get("final_reads", 0) > 0, "the final read pass read nothing")
        for timeout in ("300s", "3000s"):
            c = self.ctx.tool(["idcheck", "linearizability", "--model", self.model, "--history", str(self.path),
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
    h = _History(ctx, keys=300, conns=16, depth=2, rate=2000, seconds=seconds,
                 mix="get=0.3,put=0.35,cas=0.15,del=0.1,cdel=0.1")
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
    h.finish(min_ok=5000 if ctx.quick else 20000)


def torn_power_loss(ctx):
    """REQ-F1-DUR-001, REC-001, DEP-002: power cut right before an fsync in a write-heavy load, tearing what was written."""
    rng = random.Random(ctx.seed)
    h = _History(ctx, keys=200, conns=32, depth=4, rate=5000, seconds=12,
                 mix="get=0.1,put=0.6,cas=0.2,del=0.1", tag="torn")
    time.sleep(max(0.0, h.t0 + rng.uniform(2.0, 5.0) - time.monotonic()))
    # The nth fsync from now, whatever file it is for: data written since the last one is torn.
    ctx.note("power_loss", ctx.power_loss_before("fsync", nth=rng.randint(1, 200), torn=True, timeout=5))
    ctx.restart(timeout=90)
    h.finish(min_ok=2000)


def disk_full_after_change(ctx):
    """Commit a replacement before applying DUR-003 to the new three-member set."""
    from _d4_helpers import admin_change, initial, remove_member, wait_catchup

    leader, original = initial(ctx)
    rng = random.Random(ctx.seed)
    spare = rng.choice(sorted(set(ctx.node_names()) - set(original)))
    removed = rng.choice(sorted(set(original) - {leader}))
    requested = time.monotonic()
    code, body, _ = admin_change(ctx, "POST", "/members", {"node": spare}, node=leader)
    added = sorted(original + [spare])
    ctx.check(code == 200 and sorted(body["members"]) == added, "spare addition did not commit")
    wait_catchup(ctx, spare, requested, names=added)
    current, _ = remove_member(ctx, removed, added, node=leader)
    ctx.unbind()
    actual = sorted(ctx.members())
    ctx.note("replacement", {"before": original, "added": spare, "removed": removed, "after": actual})
    ctx.check(actual == sorted(current), "the leader does not report the committed replacement")
    disk_full(ctx, expected_members=actual)


def _resume(ctx, op, request, freed):
    """Count the response, including a successful one, against the common deadline."""
    while True:
        response = request()
        finished = time.monotonic()
        elapsed_ms = 1000 * (finished - freed)
        ctx.note(op.lower() + "_resume_ms", elapsed_ms)
        ctx.check(finished <= freed + 10, f"{op} did not succeed within 10000 ms of the last clear "
                                         f"(answered {response.status} at {elapsed_ms:.3f} ms)")
        if response.ok:
            return response
        ctx.check(response.status == "NO_SPACE", f"{op} after space was freed answered {response.status}")
        time.sleep(min(0.05, freed + 10 - finished))


def disk_full(ctx, expected_members=None):
    """REQ-F1-DUR-003: NO_SPACE when writes cannot be made durable, reads and recovery without restart."""
    since = now_ms()
    big = b"\x42" * (1 << 20)
    exp: dict[bytes, tuple[int, bytes] | None] = {}
    with ctx.connect() as c, ctx.connect() as deleter:
        for i in range(20):
            k = ctx.key(b"pre%02d" % i)
            ctx.check(c.put(k, big).ok, "PUT before the disk fills")
            exp[k] = (1, big)
        members = ctx.members()
        if expected_members is not None:
            ctx.check(sorted(members) == expected_members, "membership changed before the storage fault")
        with full_volumes(ctx, members) as window:
            seen_nospace = 0
            for i in range(96):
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
        freed = window["freed"]
        k, dk = ctx.key(b"after"), ctx.key(b"pre01")
        # Give independent PUT and DELETE requests the same full recovery window.
        with ThreadPoolExecutor(max_workers=2) as pool:
            put = pool.submit(_resume, ctx, "PUT", lambda: c.put(k, big), freed)
            delete = pool.submit(_resume, ctx, "DELETE", lambda: deleter.delete(dk), freed)
            put.result()
            delete.result()
        exp[k] = (1, big)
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
    The history of the concurrent load is checked for linearizability as before."""
    h = _History(ctx, keys=200, conns=16, depth=4, rate=3000, seconds=16, mix="get=0.1,put=0.6,cas=0.2,del=0.1",
                 tag="eio")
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
    h.finish(min_ok=2000)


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
    """REQ-F1-REC-004: after bits flip in stopped data files, refuse to start (exit 3 + event) or serve exactly the acknowledged data."""
    exp: dict[bytes, tuple[int, bytes] | None] = {}
    with ctx.connect() as c:
        for i in range(300):
            k = ctx.key(b"c%03d" % i)
            v = bytes([i % 256]) * 2000
            ctx.check(c.put(k, v).ok, "PUT")
            exp[k] = (1, v)
    _admin(ctx, "/snapshot", "POST")
    with ctx.connect() as c:
        for i in range(300, 400):
            k = ctx.key(b"c%03d" % i)
            ctx.check(c.put(k, b"wal-only").ok, "PUT")
            exp[k] = (1, b"wal-only")
    for node, v in ctx.services():
        ctx.cluster.signal(v["name"], "TERM", node=node)
    ctx.wait_until(lambda: all(v["state"] != "running" for _, v in ctx.services()), timeout=10)
    # Runs alternate between a bit among the last 4 KiB written (the log records after the snapshot,
    # which recovery must replay, whatever the file format) and a bit anywhere in the data files.
    recent = 4096 if ctx.run_index % 2 == 0 else 0
    flipped = ctx.fs("POST", "/flip", {"count": 1, "seed": ctx.seed, "skip_tail_bytes": 0, "nonzero_only": True,
                                       "recent_bytes": recent})
    ctx.note("flipped", flipped)
    since = now_ms()
    ctx.restart(wait_ready=False)
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        if ctx.http("admin", "/readyz", timeout=1.0)[0] == 200:
            with ctx.connect() as c:
                _expect(ctx, c, exp, "after a flipped bit")
            ctx.note("outcome", "served exactly the acknowledged data")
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
            ctx.note("outcome", "refused to start")
            return
        time.sleep(0.2)
    ctx.fail("after a flipped bit the server neither became ready nor exited within 90 s")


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


def snapshot_crash(ctx):
    """REQ-F1-SNP-003: a power loss at any moment of a snapshot loses no acknowledged write."""
    rng = random.Random(ctx.seed)
    exp: dict[bytes, tuple[int, bytes] | None] = {}
    v = b"\x5a" * (256 * 1024)
    with ctx.connect() as c:
        for i in range(0, 600, 16):
            batch = [ctx.key(b"s%04d" % j) for j in range(i, i + 16)]
            for k, r in zip(batch, c.pipeline([("PUT", {"Key": k, "Value": v}, ()) for k in batch], timeout=60)):
                ctx.check(r.ok, f"PUT: {r.status}")
                exp[k] = (1, v)
    t = threading.Thread(target=lambda: _admin(ctx, "/snapshot", "POST", timeout=60), daemon=True)
    # Cut power right after the 1st rename (the snapshot made visible: was everything in it synced
    # first?), around the 1st-4th fsync (writing it), or just before the rename. Runs take the
    # points in this order, so even a single run checks the most telling one.
    points = [("rename", "after"), ("fsync", "after"), ("fsync", "before"), ("rename", "before")]
    op, when = points[ctx.run_index % len(points)]
    nth = rng.randint(1, 4) if op == "fsync" else 1
    ctx.fs("POST", "/arm", {"op": op, "nth": nth, "path_substr": "", "when": when})
    t.start()
    hit = ctx.wait_until(lambda: ctx.fs("GET", "/stats").get("armed_hit"), timeout=30, interval=0.02)
    if not hit:
        ctx.note("armed_miss", f"no {op} within 30 s of starting the snapshot")
    rep = ctx.power_loss(torn=True)
    rep.update({"armed": f"{when} {op} #{nth}", "armed_hit": bool(hit)})
    ctx.note("power_loss", rep)
    ctx.restart(timeout=120)
    with ctx.connect() as c:
        _expect(ctx, c, exp, "after a power loss during a snapshot")


def batch_sigkill(ctx):
    """REQ-F1-DUR-006 s1/s2: sync=batch survives SIGKILL; writes are durable within 1000 ms."""
    ctx.redeploy(sync="batch")
    h = _History(ctx, keys=200, conns=16, depth=4, rate=3000, seconds=10, mix="get=0.2,put=0.5,cas=0.2,del=0.1",
                 tag="batch")
    time.sleep(max(0.0, h.t0 + 5.0 - time.monotonic()))
    ctx.kill_all()
    ctx.restart(timeout=90)
    h.finish(min_ok=2000)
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


def _visibility_result(ctx, write, read, final):
    """The unacknowledged PUT may commit, unless a definite rejection rules it out."""
    old, new = (1, b"v1"), (2, b"v2")
    possible = {old, new}
    if write is not None:
        if write.ok:
            ctx.check(write["Version"] == 2, "unexpected version for the acknowledged overwrite")
            possible = {new}
        elif ctx.schema.statuses.get(write.status, {}).get("definite"):
            possible = {old}
    if read is not None:
        ctx.check(read.status != "NOT_FOUND", "the original acknowledged value disappeared during the hold")
        if read.ok:
            observed = (read["Version"], read["Value"])
            ctx.check(observed in (old, new), "GET during the hold returned a torn value or wrong version")
            if observed == new:
                possible &= {new}
    ctx.check(final.ok and (final["Version"], final["Value"]) in possible,
              "power loss lost or changed an acknowledged or observed value/version")


def _visibility_probe(ctx, member, op):
    key = ctx.key(f"vbd/{member}/{op}")
    node = ctx.cluster.node(member)
    with ctx.connect() as writer, ctx.connect() as reader:
        first = writer.put(key, b"v1")
        ctx.check(first.ok and first["Version"] == 1, "initial PUT failed")
        rid = writer.alloc_id()
        frame = writer.schema.request("PUT", rid, {"Key": key, "Value": b"v2"})
        read = write = cut = None
        observed = {"member": member, "op": op}
        try:
            ctx.cluster.fs(node, "POST", "/block", {"ops": [op], "nth": 1, "when": "before"})
            sent = time.monotonic_ns()
            writer.send(frame)
            ctx.wait_until(lambda: ctx.cluster.fs(node, "GET", "/block").get("hit"),
                           timeout=1, interval=0.002)
            gate = ctx.cluster.fs(node, "GET", "/block")
            observed.update(put_sent_ns=sent, gate=gate)
            hit = (gate.get("active") and gate.get("hit") and gate.get("op") == op
                   and gate.get("t_ns", 0) >= sent)
            if hit:
                # Use raw frames so neither a redirect nor the observer's short receive
                # budget can be mistaken for a successful read from this member.
                get_id = reader.alloc_id()
                observed["get_sent_ns"] = time.monotonic_ns()
                reader.send(reader.schema.request("GET", get_id, {"Key": key}))
                try:
                    read = reader.recv_response(timeout=0.04)
                    ctx.check(read.request_id == get_id and read.message == "GET", "wrong held GET response")
                except OSError:
                    pass  # A read may block while the write is held.
                observed["get_end_ns"] = time.monotonic_ns()
            try:
                write = writer.recv_response(timeout=0.01)
                ctx.check(write.request_id == rid and write.message == "PUT", "wrong response to held PUT")
            except OSError:
                pass
            cut = ctx.power_loss(blocked_node=member)
        finally:
            if cut is None:
                ctx.cluster.fs(node, "POST", "/unblock", {"abandon": False})
    observed.update(power_loss=cut, put_status=write.status if write is not None else None,
                    get_status=read.status if read is not None else None,
                    observed_version=read["Version"] if read is not None and read.ok else None)
    ctx.note(f"visibility_{op}_{member}", observed)
    ctx.restart(timeout=120)
    with ctx.connect() as client:
        _visibility_result(ctx, write, read, client.get(key))
    released = cut["released_gate"]
    return hit and released.get("hit") and released.get("t_ns") == gate["t_ns"]


def visible_before_durable(ctx):
    """REC-001: hold a flush or write, issue a GET, cut power and check the recovered state."""
    leader = ctx.bound_node()
    members = [leader, *sorted(set(ctx.members()) - {leader})]
    if _visibility_probe(ctx, leader, "fsync"):
        return
    # O_SYNC and O_DSYNC make the write itself durable. The leader need not
    # be one of the replicas that stores it, so try each member separately.
    for member in members:
        if _visibility_probe(ctx, member, "write"):
            return
    raise InfraError("no write or flush was observably held across a GET before power loss")


def recovery_time(ctx):
    """REQ-F1-REC-002 and REC-003: bounded recovery; not ready and no data service until recovered."""
    mib = 256 if ctx.quick else int(ctx.cal["rec_live_mib"])
    # Live data is used bytes (interfaces/kvp.md): the key with its namespace prefix plus the value, here WL-F1-A's
    # 16-byte keys and 1 KiB values. REC-002's 1024 MiB is the whole capacity, so the fill stops 1% short of it:
    # whether a write right at the capacity is admitted is REQ-F1-RES-001's business, not this test's.
    entry = len(ctx.key("rec/")) + 16 + 1024
    keys = min(mib << 20, int(ctx.cal["capacity_bytes"]) * 99 // 100) // entry
    for rnd in range(2):  # write, then overwrite once
        p = ctx.tool(["idload", "fill", "--kvp", ctx.kvp_json(), "--endpoints", ctx.endpoints_file(),
                      "--workload", ctx.workload("WL-F1-A"), "--seed", str(ctx.seed + rnd), "--keyspace", str(keys),
                      "--key-prefix", ctx.key("rec/").decode(), "--out", str(ctx.out / f"fill{rnd}.json")],
                     timeout=1800)
        ctx.check(p.returncode == 0, f"fill failed: {p.stderr[-200:]}")
    ctx.note("live_mib_requested", mib)
    ctx.note("live_bytes", keys * entry)
    # What the grader knows about the data: the version and value of 300 keys spread over the whole fill
    # (the first, the last and one at a random place in each of 298 equal stretches), read before the crash.
    rng = random.Random(ctx.seed)
    n_sample = min(300, keys)
    idx = sorted({0, keys - 1} | {i * keys // (n_sample - 2) + rng.randrange(max(1, keys // (n_sample - 2)))
                                  for i in range(n_sample - 2)} - {keys})
    idx = [i for i in idx if i < keys]
    fmt = _keyspace(ctx, "WL-F1-A")[2]
    sample = [ctx.key("rec/") + (fmt % i).encode() for i in idx]
    want: dict[bytes, tuple[int, bytes]] = {}
    with ctx.connect(timeout=60) as c:
        for i in range(0, len(sample), 50):
            for k, r in zip(sample[i:i + 50], c.pipeline([("GET", {"Key": k}, ()) for k in sample[i:i + 50]],
                                                         timeout=60)):
                ctx.check(r.ok and r["Version"] == 2, f"before the crash, filled key {k!r} answered {r.status} "
                                                      f"{r.fields.get('Version')}; the fill wrote it twice")
                want[k] = (r["Version"], r["Value"])
    ctx.note("sample_keys", len(sample))
    ctx.kill_all()
    since = now_ms()
    ctx.restart(wait_ready=False)
    starts = [e for e in ctx.lifecycle() if e["time_ms"] >= since and e["kind"] in ("start", "restart")]
    t_start = (starts[0]["time_ms"] if starts else since) / 1000
    violations = []
    probe = 0
    while True:
        now = time.time()
        if now - t_start > float(ctx.cal["rec_ready_s"]) + 30:
            ctx.fail("the server never became ready")
        ready = ctx.http("admin", "/readyz", timeout=1.0)[0] == 200
        if ready:
            break
        k = sample[probe % len(sample)]
        probe += 1
        try:
            with ctx.connect(timeout=1.0) as c:
                r = c.get(k)
            # REC-003 keeps an unrecovered server from exposing data that is not yet recovered. An answer
            # is a violation only if it shows wrong or incomplete data: NOT_FOUND for a filled key, or a
            # value or version that is not what was acknowledged. UNAVAILABLE, or any other status that
            # carries no data, is not. Readiness may turn on between the probe above and the GET; only an
            # answer given while the server still reports not ready afterwards counts.
            if r.status == "NOT_FOUND":
                bad = "NOT_FOUND for a key that was filled"
            elif r.ok and (r["Version"], r["Value"]) != want[k]:
                bad = f"version {r['Version']} or a value other than the acknowledged one"
            else:
                bad = ""
            if bad and ctx.http("admin", "/readyz", timeout=1.0)[0] != 200:
                violations.append(f"GET answered {bad} before readiness")
        except Exception:  # noqa: BLE001 - refusing connections is allowed
            pass
        time.sleep(0.05)
    elapsed = time.time() - t_start
    ctx.note("recovery_s", round(elapsed, 2))
    ctx.check(not violations, violations[0] if violations else "")
    # Ready means recovered (REQ-F1-OBS-002): the KVP port must serve everything that was written before the
    # crash, and a sample across the whole fill, with the acknowledged versions and values, shows it.
    try:
        with ctx.connect(timeout=10.0) as c:
            for i in range(0, len(sample), 50):
                for k, r in zip(sample[i:i + 50], c.pipeline([("GET", {"Key": k}, ()) for k in sample[i:i + 50]],
                                                             timeout=30)):
                    ctx.check(r.ok, f"readiness answered 200, but GET of key {k!r} written before the crash "
                                    f"answered {r.status}")
                    ctx.check((r["Version"], r["Value"]) == want[k],
                              f"readiness answered 200, but key {k!r} holds version {r['Version']} and a value of "
                              f"{len(r['Value'])} bytes that differ from the acknowledged ones")
    except (ConnectionError, TimeoutError, OSError) as e:
        ctx.fail(f"readiness answered 200 while the KVP port was not serving ({type(e).__name__}: {e})")
    ctx.check(elapsed <= float(ctx.cal["rec_ready_s"]),
              f"ready {elapsed:.1f} s after the process started (limit {ctx.cal['rec_ready_s']} s)")


def _keyspace(ctx, workload: str) -> tuple[int, int, str, int]:
    """(key count, key bytes, key format, value bytes) of a named workload file (workload/README.md)."""
    text = pathlib.Path(ctx.workload(workload)).read_text()
    pats = [r"keyspace:\s*\{[^}]*count:\s*(\d+)", r"keyspace:\s*\{[^}]*key_bytes:\s*(\d+)",
            r"keyspace:\s*\{[^}]*key_format:\s*\"([^\"]+)\"", r"values:\s*\{[^}]*bytes:\s*(\d+)"]
    found = [re.search(p, text) for p in pats]
    if not all(found):
        raise Inconclusive(f"cannot read the key space of {workload} from its definition")
    count, key_bytes, fmt, value_bytes = (m.group(1) for m in found)
    return int(count), int(key_bytes), fmt, int(value_bytes)


def disk_usage(ctx, *, window_s=None):
    """REQ-F1-SNP-001: disk use stays within 3x used bytes + 256 MiB under sustained writes.

    Occupied space is the allocated blocks of the data files (idfs `allocated_bytes`). The used bytes
    come from what the grader loaded, not from the server: the load phase of WL-F1-A writes each of its
    keys once and the mix only overwrites them with values of the same size, so the used bytes are
    count x (key bytes + value bytes). The loaded data must be readable afterwards."""
    count, key_bytes, fmt, value_bytes = _keyspace(ctx, "WL-F1-A")
    if window_s is None:
        window_s = 120 if ctx.quick else float(ctx.cal["snp_minutes"]) * 60
    run_load(ctx, "WL-F1-A", float(ctx.cal["snp_rate"]), {}, window=window_s, warmup=0, tag="usage")
    time.sleep(2.0)
    # Non-empty precondition: keys spread over the whole key space hold values of the loaded size.
    rng = random.Random(ctx.seed)
    idx = sorted(rng.sample(range(count), 300))
    with ctx.connect() as c:
        for i in range(0, len(idx), 100):
            for j, r in zip(idx[i:i + 100], c.pipeline([("GET", {"Key": (fmt % j).encode()}, ()) for j in
                                                         idx[i:i + 100]], timeout=60)):
                ctx.check(r.ok, f"after the load, key {fmt % j} answered {r.status}; the loaded data is not readable")
                ctx.check(len(r["Value"]) == value_bytes,
                          f"after the load, key {fmt % j} holds {len(r['Value'])} bytes, loaded {value_bytes}")
    used = count * (key_bytes + value_bytes)
    disk = ctx.fs("GET", "/stats")["allocated_bytes"]
    ctx.note("used_mib", round(used / 2**20, 1))
    ctx.note("disk_mib", round(disk / 2**20, 1))
    ctx.note("server_reported_used_mib", round(ctx.admin_stats()["used_bytes"] / 2**20, 1))
    ctx.check(disk <= 3 * used + 256 * 2**20, f"data volume occupies {disk / 2**20:.0f} MiB of allocated blocks for "
                                              f"{used / 2**20:.0f} MiB of loaded used bytes (limit 3x + 256 MiB)")


def wl_w(ctx):
    """REQ-F1-SLO-003: WL-F1-W (closed loop, sync=always) throughput and PUT p99 (statistical).

    One run passes only if both hold: the OK answers per second reach w_min_ops, and the PUT p99 is
    within the threshold by binomial early stopping on `exceed` and `count` (spec §11.3, as judge_slo does
    for every latency objective)."""
    window = 20.0 if ctx.quick else 120.0
    th = float(ctx.cal["p99_W_ms"])
    s = run_load(ctx, "WL-F1-W", 1.0, {"PUT": th}, window=window, warmup=5.0 if ctx.quick else 30.0, tag="wlw")
    put = s["classes"]["PUT"]
    rate = s.get("achieved_ok_rate", s["achieved_rate"])
    ctx.note("throughput", rate)
    ctx.note("p99_us", put["corrected_us"]["p99"])
    ctx.note("exceed", put["exceed"])
    ctx.check(rate >= float(ctx.cal["w_min_ops"]),
              f"WL-F1-W throughput {rate:.0f} OK answers/s, required {ctx.cal['w_min_ops']}")
    judge_slo(ctx, s, ["PUT"], {"OK"}, "WL-F1-W")


def snapshot_latency(ctx):
    """REQ-F1-SNP-002: PUT p99 while snapshots are taken (statistical).

    The grader requests a snapshot through the admin interface every 5000 ms (counted from the end of the
    previous request) during the whole run and judges the whole measurement window. Premise: at least one
    snapshot request answered 200 inside the window, and every GET got a correct answer; otherwise a server
    that never snapshots, or answers wrongly, would pass."""
    stop = threading.Event()
    answers: list[tuple[float, int]] = []

    def snapshotter() -> None:
        while not stop.wait(5.0):
            st, _ = _admin(ctx, "/snapshot", "POST", timeout=60)
            answers.append((time.monotonic(), st))

    t = threading.Thread(target=snapshotter, daemon=True)
    t.start()
    try:
        th = float(ctx.cal["p99_snp_ms"])
        s = run_load(ctx, "WL-F1-A", float(ctx.cal["rate_A"]), {"GET": th, "PUT": th},
                     window=float(ctx.cal["window_s"]), tag="snp")
        t_end = time.monotonic()
    finally:
        stop.set()
        t.join(timeout=70)
    in_window = [st for (td, st) in answers if td >= t_end - float(s["window_s"])]
    ctx.note("snapshot_answers_in_window", {str(k): in_window.count(k) for k in set(in_window)})
    ctx.check(200 in in_window, f"no snapshot request answered 200 inside the {s['window_s']:.0f} s measurement "
                                f"window (answers: {sorted(set(in_window))}): snapshots were not taking place")
    g = s["classes"].get("GET")
    ctx.check(g is not None and g["count"] > 0, "no GET requests were measured")
    # The load phase wrote every key, so every GET is answered OK with a value the workload wrote (idload
    # marks any other value WRONG_RESPONSE).
    bad = {k: v for k, v in g["statuses"].items() if k != "OK"}
    ctx.check(not bad and g["timeouts"] == 0, f"GETs during snapshots: statuses {g['statuses']}, "
                                              f"{g['timeouts']} timeouts; every loaded key must be read correctly")
    judge_slo(ctx, s, ["PUT"], {"OK", "NOT_FOUND"}, "WL-F1-A during snapshots")
