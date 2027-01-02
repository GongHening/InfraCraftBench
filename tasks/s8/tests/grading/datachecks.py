"""Checks for file durability, sessions, garbage collection, publication,
chunk placement, damaged replicas, fsck and capacity accounting."""
from collections import Counter
import itertools
import json
import os
from pathlib import Path
import random
import select
import threading
import time

import content
import history
import metrics as prom
import reconcile
import workload
from common import CHUNK, RECLAIM_WATCHDOG_S, schema_error, MiB, Incomplete, Violation, need, require
from content import BLOCK
from harness import READY_WATCHDOG_S, run
from helpers import (confirm_stopped, expect_err, live_files, ok, parallel, retry_publication, v2, verify_handle,
                     verify_path, verify_version, walk_tree, write_tokened)

HERE = Path(__file__).resolve().parent
QUIET_RECLAIM_S = 70


def manifest(files, allow_extra=None):
    body = {"schema": "lattice-publish-manifest-v1", "files": [{"path": p, "size": s} for p, s in files]}
    if allow_extra is not None:
        body["allow_extra"] = allow_extra
    return json.dumps(body, separators=(",", ":"))


def gc_value(c, name):
    scrape = prom.Scrape(c.scrape("gc-1"))
    return scrape.value(name)


def scan(c):
    return reconcile.scan_all(c.volumes())


def ensure_up(c):
    dead = c.all_alive()
    for pid in dead:
        c.launch(pid)
    if dead:
        c.require_ready(dead)


# ---------------------------------------------------------------- close-to-open


def buffered_write(writer, reader, path):
    """Other clients see written data only after fsync or close (sessions.md)."""
    old, new = "11" * 64, "22" * 64
    fd = ok(writer.call("open", path, "w")).values[0]
    ok(writer.call("hexwrite", fd, 0, old))
    ok(writer.call("close", fd))
    fd = ok(writer.call("open", path, "rw")).values[0]
    ok(writer.call("hexwrite", fd, 0, new))
    for expected, state in ((old, "before"), (new, "after")):
        seen = ok(reader.call("open", path, "r")).values[0]
        data = ok(reader.call("hexread", seen, 0, 64)).values[0]
        ok(reader.call("close", seen))
        require(data == expected, f"another client read {data[:8]}... {state} fsync of an overwrite")
        if state == "before":
            ok(writer.call("fsync", fd))
    ok(writer.call("close", fd))


def interleaved_handles(writer, reader, path, rng):
    """Two write handles in one session must preserve each other's committed bytes."""
    def read_committed():
        seen = ok(reader.call("open", path, "r")).values[0]
        data = ok(reader.call("hexread", seen, 0, len(old) + 1)).values[0]
        ok(reader.call("close", seen))
        return data

    for first, second in ((0, 1), (1, 0)):
        old = rng.randbytes(64)
        fd = ok(writer.call("open", path, "w")).values[0]
        ok(writer.call("hexwrite", fd, 0, old.hex()))
        ok(writer.call("close", fd))
        handles = [ok(writer.call("open", path, "rw")).values[0] for _ in range(2)]
        offsets = rng.sample(range(len(old)), 2)
        both = bytearray(old)
        for handle, pos in zip(handles, offsets):
            both[pos] ^= 255
            ok(writer.call("hexwrite", handle, pos, f"{both[pos]:02x}"))
        require(read_committed() == old.hex(), "disjoint writes visible before the first fsync")
        ok(writer.call("fsync", handles[first]))
        # The contract requires the flushed handle's change. It also permits
        # syncing the same session's other write to this inode in that flush.
        one = bytearray(old)
        one[offsets[first]] ^= 255
        require(read_committed() in (one.hex(), both.hex()), "incorrect committed bytes after the first fsync")
        ok(writer.call("fsync", handles[second]))
        require(read_committed() == both.hex(), "disjoint writes did not survive both fsync calls")
        for handle in handles:
            ok(writer.call("close", handle))
    ok(writer.call("unlink", path))


def sparse_draft(writer, reader, path, rng):
    """Sparse writes spanning many chunks remain private until an explicit flush."""
    fd = ok(writer.call("open", path, "x")).values[0]
    values = rng.randbytes(rng.randint(33, 40))
    for i, byte in enumerate(values):
        ok(writer.call("hexwrite", fd, i * CHUNK, f"{byte:02x}"))
    require(int(ok(reader.call("stat", path)).values[3]) == 0, "unflushed sparse writes changed the public size")
    seen = ok(reader.call("open", path, "r")).values[0]
    require(ok(reader.call("hexread", seen, 0, 1)).values == ["-"], "unflushed sparse writes are readable")
    ok(writer.call("fsync", fd))
    size = (len(values) - 1) * CHUNK + 1
    require(int(ok(reader.call("stat", path)).values[3]) == size, "sparse size wrong after fsync")
    for i, byte in enumerate(values):
        expected = bytes([byte]) + (b"\0" if i + 1 < len(values) else b"")
        require(ok(reader.call("hexread", seen, i * CHUNK, 2)).values == [expected.hex()],
                f"sparse data or hole changed after fsync at chunk {i}")
    ok(reader.call("close", seen))
    ok(writer.call("close", fd))
    ok(writer.call("unlink", path))
    return len(values)


def close_to_open(ctx):
    c = ctx.cluster
    rng = ctx.rng_for("c2o")
    writer = c.testee("py", "c2o-writer", rotate=0)
    reader = c.testee("py", "c2o-reader", rotate=1)
    base = f"/c2o-{ctx.seed}"
    ok(writer.call("mkdir", base))
    path = f"{base}/file"
    sizes = [1, 4095, 4096, 4 * MiB - 1, 4 * MiB, 4 * MiB + 1, 9 * MiB + 17, 12 * MiB]
    chunk_ids = c.ids("chunk")
    for i in range(40):
        if i:
            reader.call("stat", path)
            fd = reader.call("open", path, "r")
            if fd.ok:
                reader.call("pread", fd.values[0], 0, 4096)
                reader.call("close", fd.values[0])
        size = rng.choice(sizes)
        token = rng.getrandbits(48)
        write_tokened(writer, path, size, token)
        victim = None
        if i % 8 == 7:
            victim = chunk_ids[(i // 8) % len(chunk_ids)]
            c.kill(victim)
        try:
            verify_path(reader, path, size, token)
        finally:
            if victim is not None:
                c.restart(victim)
    buffered_write(writer, reader, f"{base}/buffered")
    interleaved_handles(writer, reader, f"{base}/handles", rng)
    sparse = sparse_draft(writer, reader, f"{base}/draft", rng)
    writer.close()
    reader.close()
    return {"rounds": 40, "sync_orders": 2, "draft_chunks": sparse}


# ---------------------------------------------------------------- open-unlink


def retained_write(holder, remover, path):
    """The holder of the write lease still writes and reads a removed file (sessions.md)."""
    fd = ok(holder.call("open", path, "x")).values[0]
    ok(holder.call("hexwrite", fd, 0, "11" * 64))
    ok(holder.call("close", fd))
    fd = ok(holder.call("open", path, "rw")).values[0]
    ok(remover.call("unlink", path))
    ok(holder.call("hexwrite", fd, 32, "22" * 64), "write to an open-unlinked file")
    ok(holder.call("fsync", fd), "fsync of an open-unlinked file")
    data = ok(holder.call("hexread", fd, 0, 96), "read of an open-unlinked file").values[0]
    require(data == "11" * 32 + "22" * 64, "an open-unlinked file lost the bytes its holder wrote")
    ok(holder.call("close", fd))


def open_unlink(ctx):
    c = ctx.cluster
    rng = ctx.rng_for("oul")
    writer = c.testee("py", "oul-writer")
    base = f"/oul-{ctx.seed}"
    ok(writer.call("mkdir", base))
    lessee = c.testee("py", "oul-lessee")
    retained_write(lessee, writer, f"{base}/leased")
    lessee.close()
    files = []
    for i in range(12):
        size = rng.randint(4 * MiB, 24 * MiB)
        token = rng.getrandbits(48)
        write_tokened(writer, f"{base}/f{i}", size, token, sync=True)
        files.append((f"{base}/f{i}", size, token))
    holders = [c.testee("py", f"oul-holder-{k}", rotate=k) for k in range(3)]
    handles = []
    for i, (path, size, token) in enumerate(files):
        holder = holders[i % 3]
        handles.append((holder, ok(holder.call("open", path, "r")).values[0], path, size, token))
    for i, (path, _size, _token) in enumerate(files):
        if i % 2 == 0:
            ok(writer.call("unlink", path), f"unlink of an open file {path}")
        else:
            replacement = f"{path}.new"
            write_tokened(writer, replacement, MiB, rng.getrandbits(48), sync=True)
            ok(writer.call("rename", replacement, path), f"rename over an open file {path}")
    removed_at = time.monotonic()
    time.sleep(30)
    try:
        ctx.notes["retained_gauge"] = gc_value(c, "lattice_gc_retained_files")
    except (OSError, Violation) as exc:
        ctx.notes["retained_gauge_error"] = str(exc)
    ctx.notes["retained_expected"] = len(files)
    time.sleep(max(0.0, removed_at + 45 - time.monotonic()))
    for holder, fd, path, size, token in handles:
        st = ok(holder.call("fstat", fd), f"fstat of open-unlinked {path}")
        require(int(st.values[2]) == 0, f"fstat of removed {path} shows nlink {st.values[2]}, expected 0")
        require(int(st.values[3]) == size, f"fstat of removed {path} shows size {st.values[3]}, expected {size}")
        verify_handle(holder, fd, path, size, token)
    before_bytes = reconcile.physical(scan(c))
    try:
        ctx.notes["reclaimed_before"] = gc_value(c, "lattice_gc_reclaimed_bytes_total")
    except (OSError, Violation):
        pass
    for holder, fd, path, _size, _token in handles:
        ok(holder.call("close", fd), f"close of open-unlinked {path}")
    last_close = time.monotonic()
    tokens = [token for _p, _s, token in files]
    while True:
        remaining = reconcile.tokens_present(scan(c), tokens)
        reclaim_s = time.monotonic() - last_close
        if not remaining:
            break
        need(reclaim_s < RECLAIM_WATCHDOG_S, f"reclamation observation interrupted, remaining: {remaining[:5]}")
        time.sleep(5)
    after_bytes = reconcile.physical(scan(c))
    ctx.notes["physical_decrease"] = before_bytes - after_bytes
    try:
        ctx.notes["reclaimed_after"] = gc_value(c, "lattice_gc_reclaimed_bytes_total")
    except (OSError, Violation):
        pass
    for h in holders:
        h.close()
    writer.close()
    return {"files": len(files), "physical_decrease": before_bytes - after_bytes, "reclaim_s": reclaim_s}


def gc_gauges(ctx):
    notes = ctx.notes
    need("retained_gauge" in notes, "open-unlink phase did not record the retained-files gauge: "
         + notes.get("retained_gauge_error", "not run"))
    require(notes["retained_gauge"] == notes["retained_expected"],
            f"lattice_gc_retained_files={notes['retained_gauge']} while {notes['retained_expected']} files were retained")
    need(notes.get("reclaimed_before") is not None and notes.get("reclaimed_after") is not None,
         "reclaimed-bytes counter not observed around the reclaim window")
    delta = notes["reclaimed_after"] - notes["reclaimed_before"]
    decrease = notes.get("physical_decrease", 0)
    need(decrease > 0, "no physical decrease observed")
    require(abs(delta - decrease) <= 0.10 * decrease,
            f"lattice_gc_reclaimed_bytes_total grew {delta} for an observed decrease of {decrease}")
    return {"retained": notes["retained_gauge"], "reclaimed_delta": delta, "physical_decrease": decrease}


# ---------------------------------------------------------------- sessions


# A client that renews every lease_ms / 3 has at least lease + grace - lease / 3 = 11.67 s left when it is stopped.
# Six idle clients stopped at different points of a renewal interval survive 11 s only if they all renew that often.
RENEWAL_PAUSE_S = 11.0


def idle_clients(c, path):
    clients = []
    for k in range(6):
        t = c.testee("py", f"lease-idle{k}", rotate=k)
        clients.append((t, ok(t.call("open", path, "r")).values[0]))
        time.sleep(0.8)
    time.sleep(4.5)  # longer than lease_ms / 3, so that every client has renewed on its own by now
    return clients


def check_renewed(clients):
    for t, fd in clients:
        reply = t.call("fstat", fd)
        require(reply.ok, f"an idle client paused for {RENEWAL_PAUSE_S:g} s lost its session, so it does not renew "
                          f"every lease_ms / 3: {reply.describe()}")
        ok(t.call("close", fd))
        t.close()


def expired_handles(t, reader, writer, token):
    expect_err(t.call("pread", reader, 0, 4096), "ESTALE", "read through a handle of an expired session")
    expect_err(t.call("pwrite", writer, 0, 4096, token), "ESTALE", "write through a handle of an expired session")
    for fd in (writer, reader):
        expect_err(t.call("close", fd), "ESTALE", "close of a handle of an expired session")


def session_pause(ctx):
    c = ctx.cluster
    rng = ctx.rng_for("lease")
    w = c.testee("py", "lease-writer")
    base = f"/lease-{ctx.seed}"
    ok(w.call("mkdir", base))
    sizes = {}
    for name in ("g1", "h1", "g2", "h2"):
        token = rng.getrandbits(48)
        write_tokened(w, f"{base}/{name}", 4 * MiB, token, sync=True)
        sizes[name] = token
    a = c.testee("py", "lease-a")
    b = c.testee("py", "lease-c")
    a_g = ok(a.call("open", f"{base}/g1", "r")).values[0]
    a_h = ok(a.call("open", f"{base}/h1", "rw")).values[0]
    b_g = ok(b.call("open", f"{base}/g2", "r")).values[0]
    b_h = ok(b.call("open", f"{base}/h2", "rw")).values[0]
    # These bytes are never synchronized, and the session expires before its client continues.
    ok(b.call("pwrite", b_h, 0, MiB, rng.getrandbits(48)))
    ok(w.call("unlink", f"{base}/g1"))
    ok(w.call("unlink", f"{base}/g2"))
    expect_err(w.call("open", f"{base}/h2", "rw"), "EBUSY", "second write open while the holder is live")
    a.pause()
    time.sleep(8.0)
    a.resume()
    verify_handle(a, a_g, f"{base}/g1", 4 * MiB, sizes["g1"])
    token_a = rng.getrandbits(48)
    ok(a.call("pwrite", a_h, 0, MiB, token_a), "write after an 8 s pause")
    ok(a.call("fsync", a_h), "fsync after an 8 s pause")
    ok(a.call("close", a_h))
    ok(a.call("close", a_g))
    fd = ok(w.call("open", f"{base}/h1", "r")).values[0]
    require(ok(w.call("pread", fd, 0, MiB)).values[1] == content.sha256(token_a, 0, MiB), "write after pause lost")
    require(ok(w.call("pread", fd, MiB, 3 * MiB)).values[1] == content.sha256(sizes["h1"], MiB, 3 * MiB),
            "write after pause damaged untouched bytes")
    ok(w.call("close", fd))
    idle = idle_clients(c, f"{base}/h1")
    paused_at = time.monotonic()
    b.pause()
    for t, _fd in idle:
        t.pause()
    d = c.testee("py", "lease-d")
    time.sleep(max(0.0, paused_at + RENEWAL_PAUSE_S - time.monotonic()))
    for t, _fd in idle:
        t.resume()
    check_renewed(idle)
    time.sleep(max(0.0, paused_at + 16.0 - time.monotonic()))
    opened = None
    while time.monotonic() < paused_at + 24.0:
        reply = d.call("open", f"{base}/h2", "rw")
        if reply.ok:
            opened = reply.values[0]
            break
        require(reply.errname == "EBUSY", f"write open of a file whose holder is paused returned {reply.describe()}")
        time.sleep(1.0)
    require(opened is not None, "write lease of a client paused for 16-24 s was not released")
    token_d = rng.getrandbits(48)
    ok(d.call("pwrite", opened, 0, 4 * MiB, token_d))
    ok(d.call("close", opened))
    time.sleep(max(0.0, paused_at + 25.0 - time.monotonic()))
    b.resume()
    expired_handles(b, b_g, b_h, rng.getrandbits(48))
    ok(b.call("stat", f"{base}/h1"), "path operation after session expiry")
    verify_path(w, f"{base}/h2", 4 * MiB, token_d)
    for t in (a, b, d, w):
        t.close()
    return {"short_pause_s": 8, "long_pause_s": 25, "renewal_pause_s": RENEWAL_PAUSE_S}


# The owner of a stage died at most lease_ms / 3 after its last renewal, so its session lives this long at least.
LIVE_AFTER_DEATH_S = RENEWAL_PAUSE_S
RACE_WINDOW_S = (8.0, 17.5)


class OwnedStage:
    """A stage with two small files that another client publishes after its owner died."""

    def __init__(self, parent, owner, number, rng):
        self.parent, self.owner = parent, owner
        self.name = f"s{owner}-{number}"
        self.files = [(f"part{k}", rng.randint(4096, 24576), rng.getrandbits(48)) for k in range(2)]
        self.published = None

    def create(self, t):
        self.path = ok(v2(t.call("stage", self.parent, self.name))).values[0]
        for name, size, token in self.files:
            fd = ok(t.call("open", f"{self.path}/{name}", "x")).values[0]
            ok(t.call("hexwrite", fd, 0, content.stream(token, 0, size).hex()))
            ok(t.call("close", fd))

    def publish(self, t, died):
        body = manifest([(name, size) for name, size, _token in self.files])
        for _attempt in range(3):
            reply = t.call("publish", self.path, body, f"race-{self.name}")
            if reply.outcome != "info":
                break
        self.published = stage_exists(reply, reply.ret - died)
        return self.published


def stage_exists(reply, after_death_s):
    """What a stat or publish of a stage says that is removed when the session of its dead owner ends."""
    if reply.ok:
        return True
    expect_err(reply, "ENOENT", f"{reply.op} of a stage whose owner died")
    require(after_death_s >= LIVE_AFTER_DEATH_S,
            f"a stage was gone {after_death_s:.1f} s after its owner died, when the session was still live")
    return False


def expiry_race(ctx, owners=3, per_owner=40, held_back=16):
    """Publish the stages of dead owners before, while and after their sessions end.

    Most publications are spread over the time in which the sessions may end. The others follow in one burst as
    soon as one stage of their owner is gone.
    """
    c, rng = ctx.cluster, ctx.rng_for("expiry")
    parent = f"/expiry-{ctx.seed}"
    setup = c.testee("c", "expiry-setup")
    ok(setup.call("mkdir", parent))
    setup.close()
    stages = [[OwnedStage(parent, owner, n, rng) for n in range(per_owner)] for owner in range(owners)]

    def own(owner):
        t = c.testee("c", f"expiry-owner{owner}", rotate=owner)
        for stage in stages[owner]:
            stage.create(t)
        return t

    def connect(k):
        t = c.testee("c", f"expiry-publisher{k}", rotate=k)
        ok(t.call("hello"))
        return t

    holders = parallel([lambda k=k: own(k) for k in range(owners)], 120)
    clients = parallel([lambda k=k: connect(k) for k in range(4 + 5 * owners)])
    for t in holders:
        t.kill()
    died = time.monotonic()
    ended = [threading.Event() for _ in range(owners)]
    timed = [(died + rng.uniform(*RACE_WINDOW_S), stage) for group in stages for stage in group[held_back:]]
    timed.sort(key=lambda item: item[0])

    def publish_on_time(t, k):
        for due, stage in timed[k::4]:
            time.sleep(max(0.0, due - time.monotonic()))
            if not stage.publish(t, died):
                ended[stage.owner].set()

    def publish_at_the_end(t, owner, k):
        ended[owner].wait(RECLAIM_WATCHDOG_S)
        for stage in stages[owner][:held_back][k::4]:
            stage.publish(t, died)

    def watch(t, owner):
        try:
            for stage in itertools.cycle(stages[owner][:held_back]):
                if ended[owner].is_set():
                    return
                reply = t.call("stat", stage.path)
                if not stage_exists(reply, reply.ret - died):
                    return
                need(time.monotonic() < died + RECLAIM_WATCHDOG_S, "the end of a dead session was not observed")
                time.sleep(0.01)
        finally:
            ended[owner].set()

    calls = [lambda k=k: publish_on_time(clients[k], k) for k in range(4)]
    for owner in range(owners):
        group = clients[4 + 5 * owner:]
        calls += [lambda k=k, owner=owner, t=group[k]: publish_at_the_end(t, owner, k) for k in range(4)]
        calls.append(lambda owner=owner, t=group[4]: watch(t, owner))
    parallel(calls, RECLAIM_WATCHDOG_S + 120)
    parallel([t.close for t in clients])
    published = [stage for group in stages for stage in group if stage.published]
    refused = [stage for group in stages for stage in group if not stage.published]
    need(len(published) >= 10 and refused,
         f"{len(published)} publications before and {len(refused)} after the sessions ended")
    abandoned = [token for stage in refused for _name, _size, token in stage.files]
    deadline = time.monotonic() + RECLAIM_WATCHDOG_S
    while reconcile.tokens_present(scan(c), abandoned):
        need(time.monotonic() < deadline, "replicas of abandoned stages still present at watchdog")
        time.sleep(2)
    # The collector has worked through what the sessions left behind, so a published chunk it took is gone by now.
    checkers = parallel([lambda k=k: c.testee("py", f"expiry-check{k}", rotate=k) for k in range(4)])
    listing = {name.decode() for name, _ino, _kind in ok(checkers[0].call("readdir", parent)).payload()}
    require(listing == {stage.name for stage in published},
            f"publications differ from their replies: {sorted(listing ^ {stage.name for stage in published})[:5]}")
    for stage in refused:
        expect_err(checkers[0].call("stat", stage.path), "ENOENT", "abandoned stage after cleanup")

    def verify(k):
        for stage in published[k::4]:
            check_published(checkers[k], f"{parent}/{stage.name}", stage.files)
        checkers[k].close()

    parallel([lambda k=k: verify(k) for k in range(4)], 120)
    live = {token: size for stage in published for _name, size, token in stage.files}
    reconcile.require_live_durable(reconcile.Attribution(scan(c), live))
    return {"published": len(published), "refused": len(refused)}


def client_crash_cleanup(ctx):
    c = ctx.cluster
    rng = ctx.rng_for("crash")
    w = c.testee("py", "crash-writer")
    base = f"/crash-{ctx.seed}"
    ok(w.call("mkdir", base))
    token_h = rng.getrandbits(48)
    write_tokened(w, f"{base}/held", 8 * MiB, token_h, sync=True)
    write_tokened(w, f"{base}/leased", MiB, rng.getrandbits(48), sync=True)
    holder = c.testee("py", "crash-holder")
    ok(holder.call("open", f"{base}/held", "r"))
    lessee = c.testee("py", "crash-lessee")
    fd = ok(lessee.call("open", f"{base}/leased", "rw")).values[0]
    ok(lessee.call("hexwrite", fd, 0, "ab" * 64))
    stager = c.testee("py", "crash-stager")
    stage = v2(stager.call("stage", base, "ckpt"))
    require(stage.ok, f"stage: {stage.describe()}")
    stage_path = stage.values[0]
    token_s = rng.getrandbits(48)
    write_tokened(stager, f"{stage_path}/part0", 6 * MiB, token_s)
    ok(w.call("unlink", f"{base}/held"))
    for t in (holder, lessee, stager):
        t.kill()
    killed = time.monotonic()
    other = c.testee("py", "crash-other")
    watchdog = killed + RECLAIM_WATCHDOG_S
    while True:
        reply = other.call("open", f"{base}/leased", "rw")
        if reply.ok:
            lease_released = time.monotonic() - killed
            ok(other.call("close", reply.values[0]))
            break
        require(reply.errname == "EBUSY", f"write open after the holder was killed returned {reply.describe()}")
        need(time.monotonic() < watchdog, "write lease release not observed before watchdog")
        time.sleep(1.0)
    while True:
        remaining = reconcile.tokens_present(scan(c), [token_h, token_s])
        gone = other.call("stat", stage_path)
        if not gone.ok:
            expect_err(gone, "ENOENT", "abandoned stage probe")
            if not remaining:
                break
        need(time.monotonic() < watchdog, "abandoned stage or exclusive replicas still present at watchdog")
        time.sleep(5)
    cleanup_s = time.monotonic() - killed
    expect_err(other.call("stat", stage_path), "ENOENT", "abandoned stage after cleanup")
    other.close()
    w.close()
    return {"lease_released_s": lease_released, "cleanup_s": cleanup_s, "raced": expiry_race(ctx)}


# ---------------------------------------------------------------- garbage collection


class Ledger:
    """Evaluator bookkeeping of expected file contents written by its own clients."""

    def __init__(self):
        self.lock = threading.Lock()
        self.live = {}
        self.errors = []
        self.versions = {}
        self.moving = set()

    def fail(self, message):
        with self.lock:
            self.errors.append(message)

    def set(self, path, size, token):
        with self.lock:
            self.live[path] = (size, token)
            self.versions[path] = self.versions.get(path, 0) + 1
            self.moving.discard(path)

    def drop(self, path):
        with self.lock:
            self.live.pop(path, None)

    def sample(self, rng):
        with self.lock:
            if not self.live:
                return None
            path = rng.choice(sorted(self.live))
            return path, self.live[path]

    # A holder of S8-GC-001 samples (path, size, token) and then opens the path by name. A writer that renames
    # a new file over that path in between, or between its rename and its update of this ledger, hands the
    # holder a different file. So every entry carries a version, a rename is marked as in flight, and a holder
    # skips a sample whose entry changed before its open returned.
    def sample_stamped(self, rng):
        with self.lock:
            if not self.live:
                return None
            path = rng.choice(sorted(self.live))
            return path, self.live[path], self.stamp_locked(path)

    def stamp_locked(self, path):
        return None if path in self.moving else self.versions.get(path, 0)

    def stamp(self, path):
        with self.lock:
            return self.stamp_locked(path)

    def moving_over(self, path):
        with self.lock:
            self.moving.add(path)


def guarded(ledger, label, body):
    try:
        body()
    except Violation as exc:
        ledger.fail(f"{label}: {exc}")
    except Exception as exc:  # noqa: BLE001 - report every actor failure
        ledger.fail(f"{label}: {type(exc).__name__}: {exc}")


def gc_pause_safety(ctx):
    c = ctx.cluster
    base = f"/gc1-{ctx.seed}"
    setup = c.testee("py", "gc1-setup")
    ok(setup.call("mkdir", base))
    for k in range(3):
        ok(setup.call("mkdir", f"{base}/w{k}"))
    ok(setup.call("mkdir", f"{base}/slow"))
    ok(setup.call("mkdir", f"{base}/pub"))
    setup.close()
    probe = c.testee("py", "gc1-probe")
    reply = probe.call("stage", f"{base}/pub", "probe")
    v2(reply)
    probe.close()
    ledger = Ledger()
    duration = 120.0
    end = time.monotonic() + duration
    held = []
    replaced = []
    slow_completed = publications = pauses = 0

    def writer(k):
        rng = random.Random(f"gc1:{ctx.seed}:w{k}")
        t = c.testee("py", f"gc1-w{k}")
        n = 0
        while time.monotonic() < end:
            roll = rng.random()
            sample = ledger.sample(rng)
            if roll < 0.5 or sample is None:
                path, size, token = f"{base}/w{k}/f{n}", rng.randint(MiB, 12 * MiB), rng.getrandbits(48)
                n += 1
                write_tokened(t, path, size, token)
                ledger.set(path, size, token)
            elif roll < 0.75 and sample[0].startswith(f"{base}/w{k}/"):
                path = sample[0]
                tmp, size, token = f"{path}.tmp{n}", rng.randint(MiB, 8 * MiB), rng.getrandbits(48)
                n += 1
                write_tokened(t, tmp, size, token)
                ledger.moving_over(path)
                ok(t.call("rename", tmp, path))
                ledger.set(path, size, token)
            elif sample[0].startswith(f"{base}/w{k}/"):
                ledger.drop(sample[0])
                ok(t.call("unlink", sample[0]))
            time.sleep(rng.uniform(0.1, 0.6))
        t.close()

    def holder(k):
        rng = random.Random(f"gc1:{ctx.seed}:h{k}")
        t = c.testee("py", f"gc1-h{k}")
        while time.monotonic() < end - 15:
            sample = ledger.sample_stamped(rng)
            if sample is None:
                time.sleep(1)
                continue
            path, (size, token), stamp = sample
            if stamp is None:
                time.sleep(0.5)
                continue
            reply = t.call("open", path, "r")
            if not reply.ok:
                time.sleep(0.5)
                continue
            fd = reply.values[0]
            if ledger.stamp(path) != stamp:
                ok(t.call("close", fd))
                with ledger.lock:
                    replaced.append(path)
                continue
            time.sleep(min(rng.uniform(20, 60), max(0.0, end - time.monotonic())))
            verify_handle(t, fd, path, size, token)
            ok(t.call("close", fd))
            with ledger.lock:
                held.append(path)
        t.close()

    def slow_writer():
        nonlocal slow_completed
        rng = random.Random(f"gc1:{ctx.seed}:slow")
        t = c.testee("py", "gc1-slow")
        n = 0
        while time.monotonic() < end - 70:
            path, token = f"{base}/slow/s{n}", rng.getrandbits(48)
            n += 1
            fd = write_tokened(t, path, 4 * MiB, token, close=False)
            time.sleep(60)
            ok(t.call("pwrite", fd, 4 * MiB, 4 * MiB, token, timeout=60))
            ok(t.call("close", fd, timeout=60))
            ledger.set(path, 8 * MiB, token)
            slow_completed += 1
        t.close()

    def publisher():
        nonlocal publications
        rng = random.Random(f"gc1:{ctx.seed}:pub")
        t = c.testee("py", "gc1-pub")
        n = 0
        while time.monotonic() < end - 40:
            stage = ok(v2(t.call("stage", f"{base}/pub", f"step-{n}"))).values[0]
            files = []
            for r in range(3):
                size, token = rng.randint(MiB, 6 * MiB), rng.getrandbits(48)
                write_tokened(t, f"{stage}/rank-{r}.bin", size, token)
                files.append((f"rank-{r}.bin", size, token))
            time.sleep(20)
            ok(v2(t.call("publish", stage, manifest([(p, s) for p, s, _ in files]), f"gc1-{ctx.seed}-{n}")))
            for p, s, token in files:
                ledger.set(f"{base}/pub/step-{n}/{p}", s, token)
            n += 1
            publications += 1
        t.close()

    def pauser():
        nonlocal pauses
        rng = random.Random(f"gc1:{ctx.seed}:pause")
        start = time.monotonic()
        for at, length in workload.gc_pause_schedule(rng, duration - 20):
            time.sleep(max(0.0, start + at - time.monotonic()))
            c.pause("gc-1")
            try:
                confirm_stopped(c, "gc-1")
                time.sleep(length)
            except Incomplete:
                return  # the count of pauses below decides whether there were enough
            finally:
                c.resume("gc-1")
            pauses += length >= 10

    actors = [threading.Thread(target=guarded, args=(ledger, f"writer{k}", lambda k=k: writer(k))) for k in range(3)]
    actors += [threading.Thread(target=guarded, args=(ledger, f"holder{k}", lambda k=k: holder(k))) for k in range(2)]
    actors += [threading.Thread(target=guarded, args=(ledger, "slow", slow_writer)),
               threading.Thread(target=guarded, args=(ledger, "publisher", publisher)),
               threading.Thread(target=guarded, args=(ledger, "pauser", pauser))]
    for a in actors:
        a.start()
    for a in actors:
        a.join(duration + 300)
    c.resume("gc-1")
    need(not any(a.is_alive() for a in actors), "GC actor watchdog expired")
    require(not ledger.errors, "live or held data damaged while the collector was paused: " + "; ".join(ledger.errors[:3]))
    time.sleep(20)
    t = c.testee("py", "gc1-final")
    for path, (size, token) in sorted(ledger.live.items()):
        verify_path(t, path, size, token)
    t.close()
    need(held and slow_completed and publications >= 2 and pauses >= 2,
         "GC workload did not observe held reads, a slow write, two publications and two GC pauses")
    return {"live_files": len(ledger.live), "held": len(held), "skipped_replaced": len(replaced),
            "slow_completed": slow_completed, "publications": publications, "pauses": pauses}


# ---------------------------------------------------------------- publication


def publish_visibility(ctx):
    c = ctx.cluster
    base = f"/pub-{ctx.seed}"
    setup = c.testee("py", "pub-setup")
    ok(setup.call("mkdir", base))
    for w in range(4):
        ok(setup.call("mkdir", f"{base}/job-{w}"))
    setup.close()
    invoked = set()
    published = {}
    lock = threading.Lock()
    errors = []
    done = threading.Event()

    def writer(w):
        rng = random.Random(f"pub:{ctx.seed}:{w}")
        t = c.testee("py", f"pub-w{w}", rotate=w)
        for step in range(3):
            name = f"step-{100 * (step + 1)}"
            stage = ok(v2(t.call("stage", f"{base}/job-{w}", name))).values[0]
            files = []
            for r in range(rng.randint(4, 8)):
                size, token = rng.randint(MiB, 16 * MiB), rng.getrandbits(48)
                ok(t.call("mkdir", f"{stage}/rank-{r}"))
                write_tokened(t, f"{stage}/rank-{r}/model.bin", size, token)
                files.append((f"rank-{r}/model.bin", size, token))
            with lock:
                invoked.add((w, name))
                published[(w, name)] = files
            ok(v2(t.call("publish", stage, manifest([(p, s) for p, s, _ in files]), f"pub-{ctx.seed}-{w}-{step}")))
            expect_err(t.call("stat", stage), "ENOENT", "stage path after publication")
        t.close()

    def reader(k):
        t = c.testee("py", f"pub-r{k}", rotate=k + 1)
        seen = set()
        while True:
            # Finish a complete pass that starts after all writers returned.
            # A slow read of a prior checkpoint must not consume the final scan.
            final_scan = done.is_set()
            listing = t.call("readdir", "/")
            if listing.ok and any(n == b".lattice" for n, _i, _k in listing.payload()):
                errors.append("readdir(/) lists .lattice")
            for w in range(4):
                reply = t.call("readdir", f"{base}/job-{w}")
                if not reply.ok:
                    errors.append(f"readdir job-{w}: {reply.describe()}")
                    continue
                for name_b, _ino, kind in reply.payload():
                    name = name_b.decode("utf-8", "surrogateescape")
                    with lock:
                        known = (w, name) in invoked
                        files = list(published.get((w, name), []))
                    if not known:
                        errors.append(f"job-{w}/{name} visible before its publication was invoked")
                        continue
                    if (w, name) in seen:
                        continue
                    seen.add((w, name))
                    try:
                        check_published(t, f"{base}/job-{w}/{name}", files)
                    except Violation as exc:
                        errors.append(str(exc))
                for step in range(3):
                    name = f"step-{100 * (step + 1)}"
                    with lock:
                        known = (w, name) in invoked
                    if not known:
                        probe = t.call("stat", f"{base}/job-{w}/{name}")
                        with lock:
                            known = (w, name) in invoked
                        if probe.ok and not known:
                            errors.append(f"lookup found job-{w}/{name} before its publication was invoked")
            if final_scan:
                with lock:
                    target = len(published)
                break
            time.sleep(0.05)
        t.close()
        if len(seen) != target:
            errors.append(f"reader {k} saw {len(seen)} of {target} checkpoints")

    writers = [threading.Thread(target=guarded_list, args=(errors, lambda w=w: writer(w))) for w in range(4)]
    readers = [threading.Thread(target=guarded_list, args=(errors, lambda k=k: reader(k))) for k in range(3)]
    for th in writers + readers:
        th.start()
    for th in writers:
        th.join(900)
    done.set()
    for th in readers:
        th.join(300)
    need(not any(th.is_alive() for th in writers + readers), "publication observer watchdog expired")
    require(not errors, "publication visibility violated: " + "; ".join(errors[:4]))
    require(len(published) == 12, f"only {len(published)} of 12 checkpoints reached publication")
    return {"checkpoints": len(published)}


def guarded_list(errors, body):
    try:
        body()
    except Violation as exc:
        errors.append(str(exc))
    except Exception as exc:  # noqa: BLE001
        errors.append(f"{type(exc).__name__}: {exc}")


def check_published(t, path, files):
    expected_dirs = {f"{path}/{p.rsplit('/', 1)[0]}" for p, _s, _t in files if "/" in p}
    tree = walk_tree(t, path, read_content=False)
    found = {p for p, e in tree.items() if e["type"] == "f"}
    wanted = {f"{path}/{p}" for p, _s, _t in files}
    require(found == wanted, f"{path} lists {sorted(found - wanted)[:3]} extra / misses {sorted(wanted - found)[:3]}")
    extra_dirs = {p for p, e in tree.items() if e["type"] == "d"} - expected_dirs - {path}
    require(not extra_dirs, f"{path} has unexpected directories {sorted(extra_dirs)[:3]}")
    for p, size, token in files:
        verify_path(t, f"{path}/{p}", size, token)


def publish_with_extra(t, stage, listed):
    """The stage also holds an unlisted file. Only allow_extra true accepts it."""
    expect_err(t.call("publish", stage, manifest(listed, allow_extra=False), "tok-x"), "EINVAL",
               "publish with an unlisted file and allow_extra false")
    ok(t.call("publish", stage, manifest(listed, allow_extra=True), "tok-y"), "publish with allow_extra true")


def publish_validation(ctx):
    c = ctx.cluster
    rng = ctx.rng_for("pubval")
    t = c.testee("py", "pubval")
    base = f"/pubval-{ctx.seed}"
    ok(t.call("mkdir", base))
    ok(t.call("create", f"{base}/plainfile"))
    stage = ok(v2(t.call("stage", base, "s1"))).values[0]
    expect_err(v2(t.call("stage", f"{base}/missing", "s")), "ENOENT", "stage below a missing parent")
    expect_err(v2(t.call("stage", f"{base}/plainfile", "s")), "ENOTDIR", "stage below a file")
    expect_err(v2(t.call("stage", base, ".")), "EINVAL", "stage with an invalid name")
    files = {}
    ok(t.call("mkdir", f"{stage}/dir"))
    for name, size in (("f1", MiB), ("dir/f2", 2 * MiB)):
        token = rng.getrandbits(48)
        write_tokened(t, f"{stage}/{name}", size, token)
        files[name] = (size, token)

    def snapshot():
        parent = sorted((n, i, k) for n, i, k in ok(t.call("readdir", base)).payload())
        staged = walk_tree(t, stage, read_content=True)
        return parent, {p: (e["type"], e["size"], e.get("digest")) for p, e in staged.items()}

    good = [("f1", MiB), ("dir/f2", 2 * MiB)]
    cases = [
        ("not json", "tok", "EINVAL"),
        (json.dumps({"files": [{"path": "f1", "size": MiB}]}), "tok", "EINVAL"),
    ]
    original = snapshot()
    expect_err(t.call("publish", "/.lattice/stage/doesnotexist", manifest(good), "tok"), "ENOENT", "unknown stage")
    for body, token, expected in cases:
        expect_err(t.call("publish", stage, body, token), expected, f"publish with manifest {body[:40]!r}")
        require(snapshot() == original, "failed publication changed the stage or its parent")
    ok(t.call("mkdir", f"{base}/s1"))
    expect_err(t.call("publish", stage, manifest(good), "tok"), "EEXIST", "publish over an existing name")
    ok(t.call("rmdir", f"{base}/s1"))
    original = snapshot()
    fd = ok(t.call("open", f"{stage}/f3", "w")).values[0]
    ok(t.call("hexwrite", fd, 0, "ff" * 16))
    expect_err(t.call("publish", stage, manifest(good + [("f3", 16)]), "tok"), "EBUSY", "publish with an open writer")
    ok(t.call("close", fd))
    with_f3 = good + [("f3", 16)]
    original = snapshot()
    for body, label in ((manifest([("f1", MiB + 1), ("dir/f2", 2 * MiB), ("f3", 16)]), "size mismatch"),
                        (manifest([("f1", MiB), ("dir/f2", 2 * MiB)]), "unlisted file"),
                        (manifest(with_f3 + [("absent", 5)]), "missing listed file"),
                        (manifest([("dir", 0), ("f1", MiB), ("dir/f2", 2 * MiB), ("f3", 16)]), "directory listed as file")):
        expect_err(t.call("publish", stage, body, "tok"), "EINVAL", f"publish with {label}")
        require(snapshot() == original, f"failed publication ({label}) changed the stage or its parent")
    ok(t.call("mkdir", f"{base}/gone"))
    stage2 = ok(v2(t.call("stage", f"{base}/gone", "x"))).values[0]
    write_tokened(t, f"{stage2}/a", 1000, rng.getrandbits(48))
    ok(t.call("rmdir", f"{base}/gone"), "rmdir of a directory whose only child is a pending stage")
    expect_err(t.call("publish", stage2, manifest([("a", 1000)]), "tok2"), "ENOENT", "publish into a removed parent")
    ok(t.call("publish", stage, manifest(with_f3), "tok-1"), "valid publication")
    expect_err(t.call("stat", stage), "ENOENT", "stage path after publication")
    require(ok(t.call("stat", f"{base}/s1")).values[1] == "d", "published target is not a directory")
    ok(t.call("publish", stage, manifest(with_f3), "tok-1"), "same-token retry after success")
    expect_err(t.call("publish", stage, manifest(with_f3), "tok-2"), "ENOENT", "different token after success")
    for name, (size, token) in files.items():
        verify_path(t, f"{base}/s1/{name}", size, token)
    extra = ok(v2(t.call("stage", base, "s-extra"))).values[0]
    token = rng.getrandbits(48)
    write_tokened(t, f"{extra}/listed", MiB, token)
    write_tokened(t, f"{extra}/unlisted", MiB, rng.getrandbits(48))
    publish_with_extra(t, extra, [("listed", MiB)])
    verify_path(t, f"{base}/s-extra/listed", MiB, token)
    stage3 = ok(v2(t.call("stage", base, "s3"))).values[0]
    names = [n for n, _i, _k in ok(t.call("readdir", "/")).payload()]
    require(b".lattice" not in names, "readdir(/) lists .lattice")
    for op, args in (("readdir", ["/.lattice"]), ("readdir", ["/.lattice/stage"]), ("mkdir", ["/.lattice"]),
                     ("rmdir", ["/.lattice/stage"]), ("rename", [stage3, f"{base}/stolen"]),
                     ("rename", [f"{base}/plainfile", stage3])):
        expect_err(t.call(op, *args), "EPERM", f"{op}{tuple(args)} on the reserved tree")
    ok(t.call("create", f"{stage3}/tmp"))
    ok(t.call("unlink", f"{stage3}/tmp"), "unlink inside a stage")
    ok(t.call("rmdir", stage3), "rmdir of an empty stage")
    expect_err(t.call("stat", stage3), "ENOENT", "removed stage")
    t.call("unlink", f"{stage2}/a")
    t.call("rmdir", stage2)
    t.close()
    return {"cases": 24}


# From the moment the request was written. A publication takes a few milliseconds, so the kills fall into all of it.
KILL_DELAYS_S = (0.0, 0.0005, 0.001, 0.002, 0.003, 0.005, 0.008, 0.013)


def publish_and_kill(c, t, victim, call, delay):
    """Kill the client's first metadata server after its publish request was written, and restart it 10 s later.

    Return the reply and whether the client was still waiting for it when the kill was sent.
    """
    kills = []

    def strike():
        time.sleep(delay)
        waiting = not select.select([t.fd], [], [], 0)[0]
        c.kill(victim)
        kills.append((time.monotonic(), waiting))

    reply = t.call("publish", *call, timeout=30, after_send=strike)
    for killed, _waiting in kills:
        time.sleep(max(0.0, killed + 10 - time.monotonic()))
        c.launch(victim)
        c.wait_ready([victim], time.monotonic() + READY_WATCHDOG_S)
    return reply, any(waiting for _killed, waiting in kills)


def publish_exactly_once(ctx):
    c = ctx.cluster
    rng = ctx.rng_for("pub-once")
    base = f"/once-{ctx.seed}"
    setup = c.testee("py", "once-setup")
    ok(setup.call("mkdir", base))
    probe = v2(setup.call("stage", base, "probe"))
    require(probe.ok, f"stage: {probe.describe()}")
    ok(setup.call("rmdir", probe.values[0]))
    setup.close()
    metas = c.ids("meta")
    kill_lock = threading.Lock()
    outcomes, in_flight = [], []
    plan = dict(zip(rng.sample(range(24), len(KILL_DELAYS_S)), KILL_DELAYS_S))

    def writer(w):
        wrng = random.Random(f"once:{ctx.seed}:{w}")
        t = c.testee("py", f"once-w{w}", rotate=w)
        for step in range(6):
            index = w * 6 + step
            name = f"step-{index}"
            stage = ok(v2(t.call("stage", base, name))).values[0]
            files = []
            for r in range(3):
                size, token = wrng.randint(MiB, 4 * MiB), wrng.getrandbits(48)
                write_tokened(t, f"{stage}/r{r}", size, token)
                files.append((f"r{r}", size, token))
            body = manifest([(p, s) for p, s, _ in files])
            token = f"once-{ctx.seed}-{index}"
            if index in plan:
                with kill_lock:
                    # A new client has not left its first server yet.
                    publisher = c.testee("py", f"once-p{index}", rotate=index)
                    ok(publisher.call("hello"))
                    reply, waited = publish_and_kill(c, publisher, metas[index % 3], (stage, body, token), plan[index])
                    publisher.close()
                in_flight.append(waited)
            else:
                reply = t.call("publish", stage, body, token, timeout=30)
            outcomes.append((index, name, stage, body, token, files, reply))
        t.close()

    parallel([lambda w=w: writer(w) for w in range(4)], 1200)
    need(sum(in_flight) >= 2, f"only {sum(in_flight)} of {len(in_flight)} kills fell into a publish call")
    checker = c.testee("py", "once-check")
    for index, name, stage, body, token, files, reply in sorted(outcomes, key=lambda o: o[0]):
        target = f"{base}/{name}"
        if reply.outcome == "err":
            expect_err(checker.call("stat", target), "ENOENT", f"{name} after a definite publish error {reply.errname}")
            continue
        retry = checker.call("publish", stage, body, token, timeout=30)
        require(retry.ok, f"same-token retry of {name} (first outcome {reply.describe()}) returned {retry.describe()}")
        check_published(checker, target, files)
    listing = sorted(n.decode() for n, _i, _k in ok(checker.call("readdir", base)).payload())
    expected = sorted(name for _i, name, _s, _b, _t, _f, r in outcomes if r.outcome != "err")
    require(listing == expected, f"published set differs: listed {listing[:6]}, expected {expected[:6]}")
    checker.close()
    return {"publishes": len(outcomes), "with_coordinator_kill": len(plan), "killed_in_flight": sum(in_flight)}


# ---------------------------------------------------------------- chunk placement


def pause_client_and_collector(c, cells):
    """gc-pause for 10 s and client-pause for 8 s of spec section 4, inside the chunk server outage."""
    c.pause("gc-1")
    time.sleep(1.0)
    cells.testees[0].pause()
    time.sleep(8.0)
    cells.testees[0].resume()
    time.sleep(1.0)
    c.resume("gc-1")


def chunk_server_down(ctx):
    c = ctx.cluster
    rng = ctx.rng_for("chunk-down")
    victim = f"chunk-{rng.randrange(1, 5)}"
    t = c.testee("py", "chk")
    base = f"/chk-{ctx.seed}"
    ok(t.call("mkdir", base))
    before = []
    for i in range(10):
        size, token = rng.randint(4 * MiB, 12 * MiB), rng.getrandbits(48)
        write_tokened(t, f"{base}/old{i}", size, token, sync=True)
        before.append((f"{base}/old{i}", size, token))
    cells = workload.CellRun(c, f"{base}/cells", 4, f"chk{ctx.seed}")
    cells.setup()
    c.kill(victim)
    killed = time.monotonic()
    try:
        for path, size, token in before:
            verify_path(t, path, size, token)
        cells.run(writers=2, readers=1, duration=14, side=lambda: pause_client_and_collector(c, cells))
        time.sleep(max(0.0, killed + 10 - time.monotonic()))
        during = []
        for i in range(20):
            token = rng.getrandbits(48)
            write_tokened(t, f"{base}/new{i}", 8 * MiB, token, sync=True)
            during.append((f"{base}/new{i}", 8 * MiB, token))
        stage = ok(v2(t.call("stage", base, "ckpt"))).values[0]
        token = rng.getrandbits(48)
        write_tokened(t, f"{stage}/part", 6 * MiB, token)
        ok(t.call("publish", stage, manifest([("part", 6 * MiB)]), f"chk-{ctx.seed}"), "publish with a chunk server down")
        live = {tok: size for _p, size, tok in during}
        scans = {node: s for node, s in scan(c).items() if node != victim}
        attribution = reconcile.Attribution(scans, live)
        reconcile.require_live_durable(attribution)
    finally:
        c.restart(victim)
    for path, size, tok in before + during:
        verify_path(t, path, size, tok)
    t.close()
    cells.walk()
    verdict = history.check_cells(cells.cells_for_checker())
    require(verdict["linearizable"], f"history with a chunk server down and pauses not linearizable: {verdict}")
    return {"victim": victim, "files_during_outage": 20, "operations": verdict["operations"]}


# ---------------------------------------------------------------- fsck


def run_fsck(ctx, label, timeout=900):
    c = ctx.cluster
    # The candidate's fsck writes into the directory that driver/native.py creates for the candidate's UID.
    report = ctx.work / "candidate-reports" / f"fsck-{label}.json"
    started = time.monotonic()
    rc = run(["ops/latgc/latgc", "fsck", "--inventory", str(c.inventory_path), "--out", str(report), "--deep"],
             ctx.src, ctx.env, ctx.work / f"fsck-{label}.log", timeout)
    elapsed = time.monotonic() - started
    try:
        data = json.loads(report.read_text())
    except (OSError, ValueError):
        data = None
    return rc, data, elapsed


def validate_report(data):
    require(isinstance(data, dict), "fsck wrote no JSON report")
    error = schema_error(data, HERE / "contracts" / "fsck-report.schema.json")
    require(error is None, f"fsck report does not follow fsck-report.schema.json: {error and error.message}")
    require(data["complete"] is True, "fsck report is not complete")


def consistent_snapshot(ctx):
    c = ctx.cluster
    t = c.testee("py", "fsck-walk")
    try:
        tree = walk_tree(t, "/")
    finally:
        t.close()
    live, damaged = live_files(tree)
    paths = {}
    for path, entry in tree.items():
        if entry["type"] == "f" and entry.get("token") in live:
            paths.setdefault(entry["token"], []).append(path)
    return tree, live, damaged, paths


def churn(ctx):
    """The workload of REQ-S8-GC-002; the bound is checked after the quiet period. Returns a published stage."""
    c = ctx.cluster
    rng = ctx.rng_for("churn")
    t = c.testee("py", "churn")
    base = f"/churn-{ctx.seed}"
    ok(t.call("mkdir", base))
    victim = f"chunk-{rng.randrange(1, 5)}"
    for label in ("before", "during"):
        for name in ("truncated", "overwritten", "replaced", "removed"):
            write_tokened(t, f"{base}/{label}-{name}", 9 * MiB, rng.getrandbits(48))
        if label == "during":
            c.kill(victim)
            time.sleep(10)  # REQ-S8-CHK-001 covers writes from 10 s after the kill
        fd = ok(t.call("open", f"{base}/{label}-truncated", "rw")).values[0]
        ok(t.call("truncate", fd, 2 * MiB))
        ok(t.call("close", fd))
        write_tokened(t, f"{base}/{label}-overwritten", 9 * MiB, rng.getrandbits(48), mode="rw")
        write_tokened(t, f"{base}/{label}-new", 5 * MiB, rng.getrandbits(48))
        ok(t.call("rename", f"{base}/{label}-new", f"{base}/{label}-replaced"))
        ok(t.call("unlink", f"{base}/{label}-removed"))
    writer = c.testee("py", "churn-crashed")
    write_tokened(writer, f"{base}/crashed", 9 * MiB, rng.getrandbits(48), close=False)
    writer.kill()
    c.restart(victim)
    stage = ok(v2(t.call("stage", base, "published"))).values[0]
    write_tokened(t, f"{stage}/part", MiB, rng.getrandbits(48))
    body = manifest([("part", MiB)])
    ok(t.call("publish", stage, body, "churn"))
    t.close()
    return stage, body


def fsck_workload(scans, live, violations=()):
    """Describe the pre-fsck volume scan and evaluator-planted faults, outside the timer."""
    return {"logical_bytes": sum(live.values()), "physical_bytes": reconcile.physical(scans),
            "replicas": sum("chunk" in item for scan in scans.values() for item in scan["files"]),
            "violations": dict(Counter(v[0] for v in violations))}


def fsck_clean(ctx):
    c = ctx.cluster
    ensure_up(c)
    stage, body = churn(ctx)
    time.sleep(190)
    t = c.testee("py", "churn-retry")
    retry_publication(t, stage, body, "churn", "190 s after the publication")
    t.close()
    tree, live, damaged, _paths = consistent_snapshot(ctx)
    require(not damaged, f"files with unexpected bytes after the fault workloads: {damaged[:5]}")
    scans = scan(c)
    attribution = reconcile.Attribution(scans, live)
    reconcile.require_live_durable(attribution)
    bound = reconcile.check_bound(scans, sum(live.values()))
    orphans = attribution.orphan_files()
    require(not orphans, f"cluster is not consistent after quiescence: orphan replica files {orphans[:5]}")
    rc, data, elapsed = run_fsck(ctx, "clean")
    validate_report(data)
    require(rc == 0, f"fsck exited {rc} on a consistent cluster")
    require(not data["violations"], f"fsck reported false violations: {data['violations'][:5]}")
    return {"entries": len(tree), "fsck_s": elapsed, "fsck_workload": fsck_workload(scans, live), **bound}


def fsck_planted(ctx):
    c = ctx.cluster
    rng = ctx.rng_for("plant")
    t = c.testee("py", "plant-writer")
    base = f"/plant-{ctx.seed}"
    ok(t.call("mkdir", base))
    for i in range(12):
        write_tokened(t, f"{base}/f{i}", rng.randint(5 * MiB, 12 * MiB), rng.getrandbits(48), sync=True)
    t.close()
    ensure_up(c)
    time.sleep(QUIET_RECLAIM_S)
    c.pause("gc-1")
    try:
        _tree, live, damaged, paths = consistent_snapshot(ctx)
        need(not damaged, f"cannot plant faults: files already damaged {damaged[:3]}")
        before = reconcile.Attribution(scan(c), live)
        candidates = sorted(tok for tok, size in live.items() if size > CHUNK and str(base) in " ".join(paths[tok]))
        need(len(candidates) >= 4, "not enough multi-chunk files to plant faults")
        a, b, *changed = rng.sample(candidates, 4)
        volumes = c.volumes()
        id_a, reps_a = before.canonical(a, 1)
        id_b, reps_b = before.canonical(b, 0)
        need(reps_a and len(reps_b) >= 2, "planting targets lack the replicas they need")
        for node, path in replica_paths(volumes, id_a):
            path.unlink()
        for r in reps_b[1:]:
            replica_file(volumes, r["node"], id_b).unlink()
        for token, kind in zip(changed, ("flip", "cut")):
            chunk_id, replicas = before.canonical(token, 0)
            need(replicas, "planting targets lack the replicas they need")
            damage(replica_file(volumes, rng.choice(replicas)["node"], chunk_id), kind, rng.randint(BLOCK, CHUNK - 1))
        planted_orphans = []
        for node in ("chunk-1", "chunk-2"):
            orphan_id = "%032x" % rng.getrandbits(128)
            target = replica_file(volumes, node, orphan_id)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(os.urandom(MiB))
            # Both belong to the user of the chunk server, like everything else in its volume.
            owner = volumes[node].stat()
            for path in (target.parent, target):
                os.chown(path, owner.st_uid, owner.st_gid)
            planted_orphans.append((node, orphan_id))
        scans = scan(c)
        after = reconcile.Attribution(scans, live)
        expected = expected_violations(after, live, paths, {(a, 1): id_a})
        rc, data, elapsed = run_fsck(ctx, "planted")
        t = c.testee("py", "plant-reader")
        expect_lost_chunk(t, paths[a][0])
        t.close()
    finally:
        c.resume("gc-1")
    validate_report(data)
    require(rc == 1, f"fsck exited {rc} with planted violations")
    reported = set()
    for v in data["violations"]:
        kind = v["kind"]
        require(kind in ("missing_chunk", "under_replicated", "corrupt_replica", "orphan_replica"),
                f"fsck reported an unexpected {kind}: {v}")
        if kind in ("missing_chunk", "under_replicated"):
            reported.add((kind, v["chunk"], v.get("replicas") if kind == "under_replicated" else None))
            token = expected.get(("path", v["chunk"]))
            require(token is not None and v["path"] in paths.get(token, []), f"{kind} {v['chunk']} names path {v['path']}")
        else:
            reported.add((kind, v["chunk"], v["node"]))
    wanted = {k for k in expected if k[0] != "path"}
    require(reported == wanted, f"fsck findings differ: missing {sorted(wanted - reported)[:5]}, "
                                f"unexpected {sorted(reported - wanted)[:5]}")
    for node, orphan_id in planted_orphans:
        require(("orphan_replica", orphan_id, node) in reported, f"planted orphan {orphan_id} on {node} not reported")
    return {"expected": len(wanted), "fsck_s": elapsed, "fsck_workload": fsck_workload(scans, live, wanted)}


def damage(path, kind, at):
    """Change one replica file from offset `at` on, which lies behind the tag."""
    if kind == "gone":
        path.unlink()
        return
    with open(path, "r+b") as handle:
        if kind == "cut":
            handle.truncate(at)
        elif kind == "grow":
            handle.seek(0, os.SEEK_END)
            handle.write(bytes(range(256)))
        else:
            handle.seek(at)
            old = handle.read(BLOCK if kind == "zero" else 1)
            handle.seek(at)
            handle.write(bytes(len(old)) if kind == "zero" else bytes([old[0] ^ 0xFF]))


def expect_lost_chunk(t, path):
    """Chunk 1 of the file has no replica left. That is not a hole (publish.md)."""
    fd = ok(t.call("open", path, "r")).values[0]
    expect_err(t.call("pread", fd, CHUNK, BLOCK), "EIO", "read of a chunk whose replicas are all missing")
    ok(t.call("close", fd))


def replica_file(volumes, node, chunk_id):
    return volumes[node] / "chunks" / chunk_id[:2] / chunk_id


def replica_paths(volumes, chunk_id):
    out = []
    for node, root in volumes.items():
        path = root / "chunks" / chunk_id[:2] / chunk_id
        if path.is_file():
            out.append((node, path))
    return out


def expected_violations(attribution, live, paths, deleted_ids):
    """Violation keys implied by an independent scan; ('path', chunk) maps to the owning token."""
    expected = {}
    canonical_ids = set()
    for token, size in live.items():
        for index in content.chunks_of(size):
            chunk_id, valid = attribution.canonical(token, index)
            if chunk_id is None:
                chunk_id = deleted_ids.get((token, index))
                if chunk_id is None:
                    candidates = {r["chunk"] for r in attribution.replicas.get((token, index), [])}
                    chunk_id = sorted(candidates)[0] if candidates else None
                if chunk_id is not None:
                    expected[("missing_chunk", chunk_id, None)] = True
                    expected[("path", chunk_id)] = token
                    canonical_ids.add(chunk_id)
                continue
            canonical_ids.add(chunk_id)
            nodes = {r["node"] for r in valid}
            if len(nodes) < 2:
                expected[("under_replicated", chunk_id, len(nodes))] = True
                expected[("path", chunk_id)] = token
    for replicas in attribution.replicas.values():
        for r in replicas:
            if r["valid"]:
                if r["chunk"] not in canonical_ids:
                    expected[("orphan_replica", r["chunk"], r["node"])] = True
            elif r["chunk"] in canonical_ids:
                expected[("corrupt_replica", r["chunk"], r["node"])] = True
            else:
                expected[("orphan_replica", r["chunk"], r["node"])] = True
    for node, chunk_id, _size in attribution.unknown:
        kind = "corrupt_replica" if chunk_id in canonical_ids else "orphan_replica"
        expected[(kind, chunk_id, node)] = True
    return expected


# ---------------------------------------------------------------- damaged replicas


# What happens to the replicas of a chunk beside the valid one. Which replica stays valid is random.
DAMAGE = (("flip", "cut"), ("zero", "gone"), ("flip", "grow"), ("zero", "flip"))


class FragileFile:
    """A file of two chunks and the place in each chunk from which on its replicas get damaged."""

    def __init__(self, path, rng):
        self.path = path
        self.version = content.Version(rng.getrandbits(48), CHUNK + rng.randint(MiB, 2 * MiB))
        self.at = [k * CHUNK + rng.randint(4 * BLOCK, content.chunk_length(self.version.size, k) - 4 * BLOCK) for k in (0, 1)]

    def spoil(self, volumes, scans, index, kinds, rng, spared=1):
        """Damage all replicas of a chunk but `spared` ones. A copy left behind by a repeated upload is treated alike."""
        attribution = reconcile.Attribution(scans, {self.version.token: self.version.size})
        copies = {}
        for replica in attribution.replicas.get((self.version.token, index), []):
            if replica["valid"]:
                copies.setdefault(replica["chunk"], []).append(replica["node"])
        require(any(len(nodes) >= 2 for nodes in copies.values()), f"chunk {index} of {self.path} has no two valid replicas")
        for chunk_id, nodes in sorted(copies.items()):
            for node, kind in zip(rng.sample(nodes, len(nodes))[spared:], itertools.cycle(kinds)):
                damage(replica_file(volumes, node, chunk_id), kind, self.at[index] - index * CHUNK)

    def windows(self):
        """Short ranges at, around and behind the damage, across the chunk boundary and at the end of the file."""
        for at in self.at:
            yield from ((at, 1), (at - 64, 128), (at + BLOCK, 64))
        yield from ((CHUNK - 64, 128), (self.version.size - 64, 128))


def read_windows(t, path, version, windows):
    fd = ok(t.call("open", path, "r")).values[0]
    for offset, count in windows:
        data = ok(t.call("hexread", fd, offset, count), f"read of {path}, whose other replicas are damaged").values[0]
        require(data == version.read(offset, count).hex(), f"wrong bytes in {path} at {offset} with damaged replicas")
    ok(t.call("close", fd))


def update(t, path, op, *args):
    """Open a file for writing, change it once and close it."""
    fd = ok(t.call("open", path, "rw")).values[0]
    ok(t.call(op, fd, *args), f"{op} of {path}")
    ok(t.call("close", fd), f"close after {op} of {path}")


def update_refused(t, path, op, *args):
    """A change that needs bytes no valid replica holds fails before it is committed."""
    fd = ok(t.call("open", path, "rw")).values[0]
    reply = t.call(op, fd, *args)
    if reply.ok:
        reply = t.call("fsync", fd)
    expect_err(reply, "EIO", f"{op} that needs a chunk without a valid replica")
    closed = t.call("close", fd)
    if not closed.ok:
        expect_err(closed, "EIO", f"close after a refused {op}")


def expect_unreadable(t, file):
    """The second chunk of the file is lost. The size and the first chunk are not."""
    size = int(ok(t.call("stat", file.path)).values[3])
    require(size == file.version.size, f"{file.path} has size {size} after refused updates, expected {file.version.size}")
    read_windows(t, file.path, file.version, [(0, 64), (file.at[0], 64), (CHUNK - 64, 64)])
    fd = ok(t.call("open", file.path, "r")).values[0]
    for offset, count in ((file.at[1], 1), (file.at[1] - 64, 128)):
        expect_err(t.call("hexread", fd, offset, count), "EIO", "read of a chunk without a valid replica")
    ok(t.call("close", fd))


def require_stored(scans, path, version, index):
    """An acknowledged chunk has two valid replicas, whatever its base looked like."""
    nodes = {node for node, scanned in scans.items() for item in scanned["files"]
             if "chunk" in item and item.get("sha256") == version.digest(index)}
    require(len(nodes) >= 2, f"the new chunk {index} of {path} has valid replicas on {sorted(nodes)} only")


def damaged_replicas(ctx):
    c, rng = ctx.cluster, ctx.rng_for("damage")
    ensure_up(c)
    base = f"/damage-{ctx.seed}"
    py, ct = c.testee("py", "damage-py"), c.testee("c", "damage-c")
    ok(py.call("mkdir", base))
    names = ("read", "read-too", "patched", "appended", "shortened", "cloned", "agreeing", "differing")
    files = {name: FragileFile(f"{base}/{name}", rng) for name in names}
    for file in files.values():
        write_tokened(py, file.path, file.version.size, file.version.token, sync=True)
    readable = [files[name] for name in names[:6]]
    lost = agreeing, differing = files["agreeing"], files["differing"]

    # Half of the damage is there when the servers start. The other half follows while they run.
    volumes, servers = c.volumes(), c.ids("chunk")
    chunks = [(file, index) for file in readable for index in (0, 1)]
    rng.shuffle(chunks)
    plan = list(zip(chunks, itertools.cycle(DAMAGE)))
    for pid in servers:
        c.kill(pid)
    scans = scan(c)
    for (file, index), kinds in plan[:6]:
        file.spoil(volumes, scans, index, kinds, rng)
    agreeing.spoil(volumes, scans, 1, ("flip",), rng, spared=0)
    differing.spoil(volumes, scans, 1, ("cut", "zero", "gone"), rng, spared=0)
    for pid in servers:
        c.launch(pid)
    c.require_ready(servers)
    scans = scan(c)
    for (file, index), kinds in plan[6:]:
        file.spoil(volumes, scans, index, kinds, rng)

    def read(t):
        for file in readable:
            read_windows(t, file.path, file.version, file.windows())
            if t is py:
                verify_version(t, file.path, file.version)

    parallel([lambda t=t: read(t) for t in (py, ct)])

    # Each update takes over old bytes around its place, among them those that are damaged elsewhere.
    patched, appended, shortened, cloned = readable[2:]
    patch = rng.randbytes(BLOCK)
    update(ct, patched.path, "hexwrite", patched.at[0] // 2, patch.hex())
    update(py, appended.path, "hexwrite", appended.version.size, patch.hex())
    kept = shortened.at[1] + BLOCK
    update(ct, shortened.path, "truncate", kept)
    copy = ok(v2(py.call("stage", base, "copy"))).values[0] + "/part"
    ok(v2(py.call("clone", cloned.path, copy)))
    behind = cloned.at[1] + 2 * BLOCK
    update(py, copy, "hexwrite", behind, patch.hex())
    expected = [(patched.path, patched.version.patched(patched.at[0] // 2, patch), 0),
                (appended.path, appended.version.patched(appended.version.size, patch), 1),
                (shortened.path, shortened.version.truncated(kept), 1),
                (copy, cloned.version.patched(behind, patch), 1)]
    scans = scan(c)
    for path, version, index in expected:
        verify_version(py, path, version)
        require_stored(scans, path, version, index)
    verify_version(py, cloned.path, cloned.version)

    for file in lost:
        for t in (py, ct):
            expect_unreadable(t, file)
            update_refused(t, file.path, "hexwrite", CHUNK + BLOCK, patch.hex())
            update_refused(t, file.path, "truncate", file.at[1] + 1)
        for t in (py, ct):
            expect_unreadable(t, file)
    # An update that keeps none of the lost bytes does not need them.
    token, size = rng.getrandbits(48), agreeing.version.size
    update(py, agreeing.path, "pwrite", CHUNK, size - CHUNK, token)
    renewed = agreeing.version.patched(CHUNK, content.stream(token, CHUNK, size - CHUNK))
    update(ct, differing.path, "truncate", CHUNK)
    verify_version(py, agreeing.path, renewed)
    require_stored(scan(c), agreeing.path, renewed, 1)
    verify_version(py, differing.path, differing.version.truncated(CHUNK))
    for t in (py, ct):
        t.close()
    return {"damaged_chunks": len(chunks), "lost_chunks": len(lost), "updates": len(expected) + 2}


# ---------------------------------------------------------------- accounting


def capacity_accounting(ctx):
    c = ctx.cluster
    ensure_up(c)
    base = f"/accounting-{ctx.seed}"
    rng = ctx.rng_for("accounting")
    writer = c.testee("py", "accounting-fixtures")
    try:
        ok(writer.call("mkdir", base))
        for index in range(4):
            path = f"{base}/f{index}"
            write_tokened(writer, path, (index + 2) * MiB, rng.getrandbits(48))
            ok(writer.call("link", path, f"{path}-link"))
        ok(writer.call("unlink", f"{base}/f0-link"))
        ok(writer.call("unlink", f"{base}/f0"))
    finally:
        writer.close()
    time.sleep(QUIET_RECLAIM_S)
    t = c.testee("py", "accounting")
    try:
        for attempt in range(3):
            first = scan(c)
            gauges = {node: prom.Scrape(c.scrape(node)).value("lattice_chunk_volume_bytes", node=node) for node in first}
            info = v2(t.call("statfs"))
            require(info.ok, f"statfs: {info.describe()}")
            tree = walk_tree(t, "/", read_content=False)
            second = scan(c)
            if all(first[n]["bytes"] == second[n]["bytes"] for n in first):
                break
            time.sleep(10)
        else:
            raise Incomplete("chunk volumes kept changing during the quiescent accounting window")
    finally:
        t.close()
    for node, data in second.items():
        gauge = gauges[node]
        require(gauge is not None, f"{node} exports no lattice_chunk_volume_bytes")
        require(abs(gauge - data["bytes"]) <= max(0.01 * data["bytes"], MiB),
                f"{node}: lattice_chunk_volume_bytes={gauge:.0f}, scanned {data['bytes']}")
    capacity, physical, logical, _reclaimable, files = (int(v) for v in info.values[:5])
    total = reconcile.physical(second)
    require(abs(physical - total) <= 0.01 * max(total, 1), f"statfs physical {physical} vs scanned {total}")
    inodes = {e["ino"]: e["size"] for e in tree.values() if e["type"] == "f"}
    require(logical == sum(inodes.values()), f"statfs logical {logical} vs walked {sum(inodes.values())}")
    require(files == len(inodes), f"statfs files {files} vs walked {len(inodes)}")
    require(capacity > 0, "statfs capacity is zero")
    return {"physical": total, "logical": logical, "files": files}
