# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Checks of incremental checkpoints: the clone interface, the lifetime of shared chunks and clones of changing files.
Each check has a deployment of its own."""
from collections import Counter
import errno
import hashlib
import math
import signal
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import content
import reconcile
from common import CHUNK, MiB, RECLAIM_WATCHDOG_S, Violation, need, require
from content import BLOCK
from datachecks import manifest, replica_paths, run_fsck, validate_report
from helpers import (Crew, confirm_stopped, expect_err, ok, parallel, read_key, retry_publication, v2, verify_version,
                     write_tokened)


def _number(reply, index=0):
    values = ok(reply).values
    require(len(values) > index and values[index].isascii() and values[index].isdecimal()
            and len(values[index]) <= 20, f"bad {reply.op} field {index}: {values[:6]}")
    return int(values[index])


def _clone_inode(reply):
    ino = _number(v2(reply))
    require(len(reply.values) == 1 and 1 < ino < 2**64, f"bad clone reply: {reply.values}")
    return ino


def _api_error(reply, name, python):
    if name == "ETIMEDOUT":
        # LTP marks a real deadline error ambiguous even when the reply arrived.
        require(not reply.lost and reply.outcome == "info" and reply.errname == name, reply.describe())
    else:
        expect_err(v2(reply), name)
    number = getattr(errno, name)
    require(reply.errno == number, f"{name} mapped to {reply.errno}, expected {number}")
    if python:
        expected = type(OSError(number, name)).__name__
        require(reply.errclass == expected, f"{name} mapped to {reply.errclass}, expected {expected}")


def _identity(reply, ino, size, links=1):
    require(ok(reply).values[:4] == [str(ino), "f", str(links), str(size)],
            f"{reply.op} expected file {(ino, links, size)}, got {reply.values}")


def _sample(t, path, samples):
    fd = _number(t.call("open", path, "r"))
    try:
        for offset, expected in samples:
            data = ok(t.call("hexread", fd, offset, len(expected))).values
            require(data == [expected.hex()], f"wrong bytes in {path} at {offset}")
    finally:
        ok(t.call("close", fd))


def clone_contract(ctx):
    c, rng = ctx.cluster, ctx.rng_for("clone-contract")
    py, ct = c.testee("py"), c.testee("c")
    root = f"/r-{rng.getrandbits(48):x}"
    ok(py.call("mkdir", root))
    stage = ok(v2(py.call("stage", root, "next"))).values[0]
    target = root + "/next"
    names = [root + "/left", root + "/right"]
    tails = [rng.randbytes(96), rng.randbytes(96)]
    offset = 2 * CHUNK + rng.randint(8, 4096)
    size = offset + len(tails[0])
    sources = []
    for path, data in zip(names, tails):
        fd = _number(ct.call("open", path, "w"))
        require(_number(ct.call("hexwrite", fd, offset, data.hex())) == len(data), "short sparse write")
        ok(ct.call("close", fd))
        sources.append(_number(py.call("stat", path)))
    src = names[0]
    alias = root + "/alias"
    ok(py.call("link", src, alias))
    existing, dst = stage + "/occupied", stage + "/copy"
    occupied = _number(ct.call("create", existing))
    writer = _number(ct.call("open", alias, "rw"))
    cases = [(src, dst, "EBUSY"), (src, existing, "EEXIST"), (src, root + "/bad", "EPERM"),
             (existing, dst, "EPERM"), (src, stage, "EPERM"), (root, dst, "EISDIR"),
             (src + "/x", dst, "ENOTDIR"), (root + "/missing", dst, "ENOENT"),
             (src, existing + "/x", "ENOTDIR"), (src, stage + "/missing/x", "ENOENT"),
             ("", dst, "EINVAL"), (names[1], "", "EINVAL"),
             (names[1] + "\x00suffix", dst, "EINVAL"), (names[1], dst + "\x00suffix", "EINVAL"),
             (src, stage + "/.", "EINVAL"), (src, stage + "/" + "z" * 256, "ENAMETOOLONG")]
    for peer in (py, ct):
        for source, dest, expected in cases:
            _api_error(peer.call("clone", source, dest), expected, peer is py)
    ok(ct.call("close", writer))
    expect_err(py.call("stat", root + "/bad"), "ENOENT")
    require(ok(py.call("readdir", stage)).payload() == ((b"occupied", occupied, "f"),),
            "rejected clones changed the stage")
    ok(py.call("unlink", existing))
    copy = _clone_inode(ct.call("clone", alias, dst))
    require(copy not in sources + [occupied], "clone reused an inode")
    _identity(py.call("stat", src), sources[0], size, 2)
    _identity(py.call("stat", dst), copy, size)
    expect_err(ct.call("stat", target), "ENOENT")

    # Replacement removes one staged name while the old inode is pinned.
    # Both sources still own their data when the replaced handle closes.
    victim, tmp = stage + "/victim", stage + "/incoming"
    old = _clone_inode(py.call("clone", names[0], victim))
    new = _clone_inode(ct.call("clone", names[1], tmp))
    require(len(set(sources + [occupied, copy, old, new])) == 6, "replacement clone reused an inode")
    retained = _number(py.call("open", victim, "r"))
    ok(ct.call("rename", tmp, victim))
    expect_err(py.call("stat", tmp), "ENOENT")
    _identity(py.call("fstat", retained), old, size, 0)
    require(ok(py.call("hexread", retained, offset, 96)).values == [tails[0].hex()],
            "replacement changed the retained clone")
    _identity(py.call("stat", victim), new, size)
    _sample(py, victim, [(offset, tails[1])])
    ok(ct.call("unlink", victim))
    ok(py.call("close", retained))
    for path, data in zip(names, tails):
        _sample(ct, path, [(offset, data)])

    # Two live sessions contend for one staged name. Verify the bytes of
    # the winning source, not just a pair of plausible return codes.
    race = stage + "/race"
    start = threading.Barrier(2)

    def compete(i):
        start.wait()
        return (py, ct)[i].call("clone", names[i], race)

    with ThreadPoolExecutor(max_workers=2) as pool:
        replies = list(pool.map(compete, (0, 1)))
    require(sum(r.ok for r in replies) == 1, f"clone race: {[r.describe() for r in replies]}")
    winner = 0 if replies[0].ok else 1
    won = _clone_inode(replies[winner])
    require(won not in sources + [copy, occupied, old, new], "racing clone reused an inode")
    _api_error(replies[1 - winner], "EEXIST", winner == 1)
    _identity(ct.call("stat", race), won, size)
    _sample(ct, race, [(CHUNK, bytes(256)), (offset, tails[winner])])

    # Truncate only the clone's final extent. Growth must leave a zero tail.
    fd = _number(py.call("open", dst, "rw"))
    body = manifest([("copy", size), ("race", size)])
    expect_err(ct.call("publish", stage, body, "busy"), "EBUSY")
    ok(py.call("truncate", fd, offset + 31))
    ok(py.call("truncate", fd, size))
    ok(py.call("close", fd))
    _sample(ct, src, [(offset, tails[0])])
    ok(ct.call("publish", stage, body, "finished"))
    _api_error(py.call("clone", src, dst), "ENOENT", True)
    for peer in (py, ct):
        peer.close()
    c.stop_all()
    ready = c.start()
    peer = c.testee("py")
    retry_publication(peer, stage, body, "finished", "after the restart")
    for name, ino, data in (("copy", copy, tails[0][:31] + bytes(65)), ("race", won, tails[winner])):
        path = target + "/" + name
        _identity(peer.call("stat", path), ino, size)
        _sample(peer, path, [(0, bytes(64)), (CHUNK, bytes(512)), (offset, data)])
    # An independent writer can now truncate the source without affecting
    # the published winner.
    writer = _number(peer.call("open", names[winner], "w"))
    ok(peer.call("close", writer))
    _sample(peer, target + "/race", [(offset, tails[winner])])
    peer.close()
    return {"error_pairs": len(cases), "race_winner": winner, "inode": won, "restart_s": ready}


BLOCKS = 16
SIZE = BLOCKS * CHUNK


class Versions:
    """Track expected bytes by SHA-256. A, B and C have identical LTAGs."""

    def __init__(self, rng):
        self.token = rng.getrandbits(64)
        self.index = rng.randrange(BLOCKS)
        within = rng.randint(64, CHUNK - 4096 - 64)
        self.offset = self.index * CHUNK + within
        self.patch = {v: rng.randbytes(4096) for v in "BC"}
        self.hashes = {"A": [content.chunk_sha256(self.token, i, SIZE) for i in range(BLOCKS)]}
        old = content.stream(self.token, self.index * CHUNK, CHUNK)
        for v, patch in self.patch.items():
            self.hashes[v] = self.hashes["A"].copy()
            changed = old[:within] + patch + old[within + len(patch):]
            self.hashes[v][self.index] = hashlib.sha256(changed).hexdigest()
        self.ids = {}
        self.nodes = {}
        self.samples = []

    def read(self, py, fd, version):
        for i, expected in enumerate(self.hashes[version]):
            reply = ok(py.call("pread", fd, i * CHUNK, CHUNK))
            require(reply.values == [str(CHUNK), expected, content.tag(self.token, i).hex()],
                    f"{version} read differs at block {i}: {reply.values[:3]}")
        require(_number(py.call("pread", fd, SIZE, 1)) == 0, f"{version} missing EOF")

    def read_path(self, py, path, version):
        fd = _number(py.call("open", path, "r"))
        try:
            self.read(py, fd, version)
        finally:
            ok(py.call("close", fd))

    def sample(self, c, reader, label, versions):
        # The deployment contains these regular files only. Every replica
        # must name one expected version, even before a branch is published.
        scans = reconcile.scan_all(c.volumes())
        expected = {digest for v in versions for digest in self.hashes[v]}
        found = {digest: set() for digest in expected}
        seen_files = set()
        for node, scan in scans.items():
            require(not scan["symlinks"], f"{label}: symlink in volume {node}")
            for item in scan["files"]:
                if "chunk" not in item:
                    continue
                digest = item.get("sha256")
                require(item["size"] == CHUNK and digest in expected,
                        f"{label}: unexpected replica {node}/{item['chunk']} ({digest})")
                try:
                    st = (c.volumes()[node] / item["path"]).lstat()
                except FileNotFoundError:
                    raise Violation(f"{label}: replica disappeared during stable scan") from None
                identity = st.st_dev, st.st_ino
                require(identity not in seen_files, f"{label}: replica files alias the same host inode")
                seen_files.add(identity)
                cid = item["chunk"]
                require(self.ids.setdefault(digest, cid) == cid,
                        f"{label}: digest {digest} copied to a different chunk ID {cid}")
                found[digest].add(node)
        require(len(set(self.ids.values())) == len(self.ids), f"{label}: a chunk ID changed contents")
        for digest, nodes in found.items():
            require(len(nodes) >= 2 and self.nodes.get(digest, set()) <= nodes,
                    f"{label}: lost replicas for {digest}, remaining on {sorted(nodes)}")
            self.nodes[digest] = nodes
        physical = reconcile.physical(scans)
        unique = len(expected) * CHUNK
        logical = len(versions) * SIZE
        require(physical <= 3.03 * unique + 32 * MiB, f"{label}: {physical} physical bytes for {unique} unique")
        info = v2(reader.call("statfs"))
        require(_number(info, 2) == logical and _number(info, 4) == len(versions),
                f"{label}: wrong logical size or inode count {info.values}")
        require(abs(_number(info, 1) - physical) <= 0.01 * physical,
                f"{label}: statfs {info.values} disagrees with physical bytes {physical}")
        self.samples.append({"phase": label, "files": len(versions), "logical": logical, "physical": physical,
                             "unique": unique, "replicas": len(seen_files)})

    def wait_retired(self, c, hashes, start, reader=None, stage=None):
        ids = {self.ids[h] for h in hashes}
        deadline = time.monotonic() + RECLAIM_WATCHDOG_S
        absent = stage is None
        while True:
            if not absent:
                reply = reader.call("stat", stage)
                if not reply.ok:
                    expect_err(reply, "ENOENT")
                    absent = True
            pending = [cid for cid in ids if replica_paths(c.volumes(), cid)]
            now = time.monotonic()
            if absent and not pending:
                return now - start
            need(now < deadline, f"reclamation watchdog expired: stage_absent={absent}, IDs={pending[:4]}")
            time.sleep(min(0.2, deadline - now))


def _check_publish_reply(result):
    # Only metadata and C's owner were killed. A lost reply from B's
    # publisher cannot stand in for the SDK's explicit deadline error.
    require(not result.lost, "publisher gave no LTP reply during metadata failover")
    require(result.errname != "EAGAIN", "publish exposed a transient failure")
    if result.outcome == "info":
        _api_error(result, "ETIMEDOUT", True)
        # ETIMEDOUT denotes expiry of the configured SDK deadline (errno.md).
        require(9 <= result.elapsed <= 11.5, f"invalid publish timeout: {result.elapsed:.3f}s")


def _publish_fault(c, reader, publisher, victim, owner, source, stage, target, body, token,
                   held, ino_a, versions):
    gc = "gc-1"
    c.pause(gc)
    paused = time.monotonic()
    killed_meta = []

    def interrupt():
        need(c.alive(victim), "metadata victim exited before publish dispatch")
        killed_meta.append(time.monotonic())
        c.signal(victim, signal.SIGKILL)
        c.events.append({"t": killed_meta[0], "action": "SIGKILL", "process": victim})

    try:
        confirm_stopped(c, gc)
        ok(reader.call("unlink", source))
        expect_err(reader.call("stat", source), "ENOENT")
        _identity(reader.call("fstat", held), ino_a, SIZE, 0)
        old = content.stream(versions.token, versions.offset, 4096)
        require(ok(reader.call("hexread", held, versions.offset, 4096)).values == [old.hex()],
                "base version changed while GC was paused")
        need(owner.proc.poll() is None, "stage owner already exited")
        killed = time.monotonic()
        owner.kill()
        need(owner.proc.poll() == -signal.SIGKILL, "stage owner missed SIGKILL")
        c.events.append({"t": killed, "action": "SIGKILL", "process": owner.name})
        result = v2(publisher.call("publish", stage, body, token, after_send=interrupt))
        need(killed_meta and result.invoke <= killed_meta[0] <= result.ret, "missed publish pipe window")
        need(c.procs[victim].wait(timeout=5) == -signal.SIGKILL, "metadata victim missed SIGKILL")
        _check_publish_reply(result)
    finally:
        time.sleep(max(0, paused + 12 - time.monotonic()))
        c.resume(gc)
    pause_s = time.monotonic() - paused
    need(10 <= pause_s <= 45 and c.alive(gc), "invalid collector pause")
    # Query the surviving metadata processes while the victim is still down.
    time.sleep(max(0, killed_meta[0] + 15 - time.monotonic()))
    need(time.monotonic() < killed_meta[0] + 30, "missed metadata outage observation")
    visible = reader.call("stat", target)
    if visible.ok:
        require(result.outcome != "err", "definite publish failure exposed the target")
        expect_err(reader.call("stat", stage), "ENOENT")
        _sample(reader, target + "/part", [(versions.offset, versions.patch["B"])])
    else:
        expect_err(visible, "ENOENT")
        require(not result.ok, "acknowledged publish missing during outage")
        if result.outcome == "err":
            ok(reader.call("stat", stage))
    time.sleep(max(0, killed_meta[0] + 30 - time.monotonic()))
    c.restart(victim)
    if result.outcome == "err":
        expect_err(reader.call("stat", target), "ENOENT")
        ok(reader.call("stat", stage))
    if visible.ok:
        ok(reader.call("stat", target))
        expect_err(reader.call("stat", stage), "ENOENT")
    ok(reader.call("publish", stage, body, token))
    ok(reader.call("publish", stage, body, token))
    expect_err(reader.call("publish", stage, body, token + "-other"), "ENOENT")
    expect_err(reader.call("stat", stage), "ENOENT")
    fault = {"victim": victim, "first_publish": result.outcome, "first_errno": result.errname,
             "first_publish_s": result.elapsed, "outage_stat_s": visible.elapsed,
             "visible_during_outage": visible.ok, "gc_pause_s": pause_s}
    return killed, result.invoke, fault


def clone_lifetime(ctx):
    c, rng = ctx.cluster, ctx.rng_for("reflink-lifetime")
    versions = Versions(rng)
    reader, owner_b, owner_c = c.testee("py"), c.testee("c"), c.testee("py")
    root = f"/job-{rng.getrandbits(48):x}"
    ok(reader.call("mkdir", root))
    source = root + "/base"
    write_tokened(reader, source, SIZE, versions.token)
    ino_a = _number(reader.call("stat", source))
    held = _number(reader.call("open", source, "r"))
    versions.sample(c, reader, "base", "A")
    targets = {v: f"step-{rng.getrandbits(48):x}" for v in "BC"}
    stages, inodes = {}, {}
    for v, owner in (("B", owner_b), ("C", owner_c)):
        stage = ok(v2(owner.call("stage", root, targets[v]))).values[0]
        stages[v] = stage
        path = stage + "/part"
        inodes[v] = _clone_inode(owner.call("clone", source, path))
        _identity(reader.call("stat", path), inodes[v], SIZE)
        expect_err(reader.call("stat", root + "/" + targets[v]), "ENOENT")
        versions.read_path(reader, path, "A")
    require(len({ino_a, *inodes.values()}) == 3, "clones need independent inodes")
    _identity(reader.call("stat", source), ino_a, SIZE)
    versions.sample(c, reader, "shared", "AAA")
    for v, owner in (("B", owner_b), ("C", owner_c)):
        fd = _number(owner.call("open", stages[v] + "/part", "rw"))
        sent = owner.call("hexwrite", fd, versions.offset, versions.patch[v].hex())
        require(_number(sent) == 4096, "short branch write")
        if v == "B":
            ok(owner.call("fsync", fd))
        ok(owner.call("close", fd))
    for v in "BC":
        versions.read_path(reader, stages[v] + "/part", v)
    versions.read(reader, held, "A")
    versions.sample(c, reader, "diverged", "ABC")
    shared = versions.samples[-1]
    rc, report, fsck_s = run_fsck(ctx, "shared")
    validate_report(report)
    require(rc == 0 and not report["violations"] and report["checked"]["chunks"] == BLOCKS + 2
            and report["checked"]["replicas"] == versions.samples[-1]["replicas"],
            f"fsck miscounted shared chunks: {report['checked']}, violations={report['violations'][:3]}")

    target = root + "/" + targets["B"]
    stage_ino = _number(reader.call("stat", stages["B"]))
    rotate = rng.randrange(3)
    publisher = c.testee("py", rotate=rotate)
    ok(publisher.call("hello"))
    body, token = manifest([("part", SIZE)]), f"pub-{rng.getrandbits(64):x}"
    killed, invoked, fault = _publish_fault(c, reader, publisher, c.ids("meta")[rotate], owner_c, source,
                                            stages["B"], target, body, token, held, ino_a, versions)
    require(ok(reader.call("readdir", root)).payload() == ((targets["B"].encode(), stage_ino, "d"),),
            "publication changed the stage identity or exposed extra names")
    require(ok(reader.call("readdir", target)).payload() == ((b"part", inodes["B"], "f"),),
            "published file lost its identity or directory contains extra entries")
    _identity(reader.call("fstat", held), ino_a, SIZE, 0)
    versions.read(reader, held, "A")
    versions.read_path(reader, target + "/part", "B")
    # This includes the scheduled outage, restart and readback. It is an
    # upper bound on time to availability, independent of the first response.
    fault["verified_read_s"] = time.monotonic() - invoked

    times = {}
    index = versions.index
    times["C"] = versions.wait_retired(c, [versions.hashes["C"][index]], killed, reader, stages["C"])
    versions.sample(c, reader, "owner-expired", "AB")
    versions.read(reader, held, "A")
    versions.read_path(reader, target + "/part", "B")
    closed = ok(reader.call("close", held)).ret
    times["A"] = versions.wait_retired(c, [versions.hashes["A"][index]], closed)
    versions.sample(c, reader, "last-handle", "B")
    _identity(owner_b.call("stat", target + "/part"), inodes["B"], SIZE)
    versions.read_path(reader, target + "/part", "B")
    removed = ok(owner_b.call("unlink", target + "/part")).ret
    expect_err(reader.call("stat", target + "/part"), "ENOENT")
    times["B"] = versions.wait_retired(c, versions.hashes["B"], removed)
    time.sleep(0.2)  # let the last replica operation finish removing sidecars
    versions.sample(c, reader, "last-owner", "")
    for t in (reader, owner_b, publisher):
        t.close()
    return {"fault": fault, "offset": versions.offset, "reclaimed_s": times, "fsck_s": fsck_s,
            "fsck_workload": {"logical_bytes": shared["logical"], "unique_bytes": shared["unique"],
                              "physical_bytes": shared["physical"], "replicas": shared["replicas"], "violations": {}},
            "observations": versions.samples, "chunk_ids_by_sha256": versions.ids,
            "replica_nodes_by_sha256": {h: sorted(nodes) for h, nodes in versions.nodes.items()}}


# ---------------------------------------------------------------- clones of changing sources


RACE_RUN_S = 30.0
RACE_SOURCES = ((CHUNK + 16 * BLOCK, 0.4), *[(24 * BLOCK, 0.04)] * 3)  # size and longest rest between two changes
RACE_KEPT = 6
MIN_CLONES = 50
MIN_OVERLAPS = 10
# The session of the dead owner ends 12 to 16 s after the kill, while the collector stands still.
OWNER_STAGES_S, OWNER_KILLED_S, COLLECTOR_STOPS_S, COLLECTOR_STOPPED_S = 4.0, 6.0, 10.0, 12.0


class Timeline:
    """What a public name stood for, as its only writer changed it: a version, "ENOENT" or, open for writing, "EBUSY"."""

    def __init__(self):
        self.states, self.invoked, self.returned = [], [], []

    def enter(self, state, invoked, returned):
        self.states.append(state)
        self.invoked.append(invoked)
        self.returned.append(returned)

    def lasted(self, at, invoke, ret):
        """Whether the state may have existed at some instant of a call."""
        end = self.returned[at + 1] if at + 1 < len(self.states) else math.inf
        return self.invoked[at] <= ret and invoke <= end

    def changed(self, invoke, ret):
        """Whether a call overlaps a change."""
        return any(first <= ret and invoke <= last for first, last in zip(self.invoked, self.returned))

    def fault(self, clones):
        """Say which (invoke, return, outcome) no order of all clones and changes explains, or return None.

        A clone that starts after another one returned must not see an earlier state. Giving every clone the
        earliest state that fits leaves the most room for the later ones, so this finds an order if there is one.
        """
        placed = []
        for invoke, ret, outcome in sorted(clones, key=lambda row: row[:2]):
            fits = [at for at, state in enumerate(self.states) if state == outcome and self.lasted(at, invoke, ret)]
            if not fits:
                what = outcome if isinstance(outcome, str) else f"a version of {outcome[0]} bytes"
                return f"a clone returned {what}, which the source was at no instant of the call"
            earliest = max((at for returned, at in placed if returned < invoke), default=0)
            later = [at for at in fits if at >= earliest]
            if not later:
                return "a clone returned an older state than a clone that had completed before"
            placed.append((ret, later[0]))
        return None


def change(t, fd, version, rng):
    """Overwrite one block or cut the last chunk, never touching a tag. Return the version this makes."""
    chunks = content.chunks_of(version.size)
    length = content.chunk_length(version.size, chunks[-1])
    if rng.random() < 0.3 and length > 4 * BLOCK:
        size = chunks[-1] * CHUNK + rng.randint(4 * BLOCK, length - 1)
        ok(t.call("truncate", fd, size))
        return version.truncated(size)
    index = rng.choice(chunks)
    at = index * CHUNK + rng.randint(content.TAG_LEN, content.chunk_length(version.size, index) - BLOCK)
    data = rng.randbytes(BLOCK)
    ok(t.call("hexwrite", fd, at, data.hex()))
    return version.patched(at, data)


class Source:
    """A public file that one client keeps changing, all contents it ever had, and what clones of it returned."""

    def __init__(self, path, size, rest, rng):
        self.path, self.size, self.rest, self.rng = path, size, rest, rng
        self.timeline = Timeline()
        self.contents = {}
        self.clones = []
        self.changing = threading.Event()

    def commit(self, version, t, op, *args):
        """Make a version current. Its content is on record before any client can see it."""
        self.contents[version.key()] = self.current = version
        self.changing.set()
        try:
            reply = ok(t.call(op, *args))
        finally:
            self.changing.clear()
        self.timeline.enter(version.key(), reply.invoke, reply.ret)

    def replace(self, t):
        version = content.Version(self.rng.getrandbits(48), self.size + self.rng.randrange(BLOCK))
        write_tokened(t, f"{self.path}.new", version.size, version.token)
        self.commit(version, t, "rename", f"{self.path}.new", self.path)

    def recreate(self, t):
        gone = ok(t.call("unlink", self.path))
        self.timeline.enter("ENOENT", gone.invoke, gone.ret)
        self.replace(t)

    def rewrite(self, t):
        opened = ok(t.call("open", self.path, "rw"))
        self.timeline.enter("EBUSY", opened.invoke, opened.ret)
        self.commit(change(t, opened.values[0], self.current, self.rng), t, "close", opened.values[0])

    def keep_changing(self, t, end):
        while time.monotonic() < end:
            self.rng.choice((self.replace, self.rewrite, self.rewrite, self.recreate))(t)
            time.sleep(self.rng.uniform(0.0, self.rest))
        t.close()


class Cloner:
    """A client that turns clones into checkpoints, keeps the latest and removes the older ones."""

    def __init__(self, c, base, k, sources, inodes, rng):
        self.base, self.k, self.sources, self.inodes, self.rng = base, k, sources, inodes, rng
        self.reader = c.testee("py", f"race-reader{k}", rotate=k)
        self.tool = c.testee("c", f"race-cloner{k}", rotate=k) if k % 2 else self.reader
        self.count = 0
        self.kept = []
        self.resample = threading.Event()

    def clone(self, source, path):
        """The version a new clone holds, or None when the source was absent or open for writing."""
        reply = v2(self.tool.call("clone", source.path, path))
        if reply.ok:
            ino = _clone_inode(reply)
            require(self.inodes.setdefault(ino, path) == path, f"{path} and {self.inodes[ino]} got the same inode {ino}")
            outcome = read_key(self.reader, path)
            require(outcome in source.contents, f"a clone of {source.path} holds {outcome}, which the source never held")
        else:
            outcome = reply.errname
            require(outcome in ("EBUSY", "ENOENT"), f"clone of a changing file: {reply.describe()}")
        source.clones.append((reply.invoke, reply.ret, outcome))
        return source.contents.get(outcome)

    def stage(self, clones):
        """A new stage with clones of random sources, some of them changed or removed again."""
        self.count += 1
        name = f"k{self.k}-{self.count}"
        stage = ok(v2(self.tool.call("stage", self.base, name))).values[0]
        files = {}
        for j in range(clones + int(self.resample.is_set())):
            path = f"{stage}/f{j}"
            # During a supplemental attempt prefer a source whose writer
            # is dispatching a change. Only recorded pipe intervals count.
            active = [s for s in self.sources if s.changing.is_set()] if j == clones else []
            version = self.clone(self.rng.choice(active or self.sources), path)
            if version is None:
                continue
            roll = self.rng.random()
            if roll < 0.15:
                ok(self.tool.call("unlink", path))
                continue
            if roll < 0.6:
                fd = ok(self.tool.call("open", path, "rw")).values[0]
                version = change(self.tool, fd, version, self.rng)
                ok(self.tool.call("close", fd))
            files[f"f{j}"] = version
        return name, stage, files

    def save(self):
        name, stage, files = self.stage(3)
        if not files:
            ok(self.tool.call("rmdir", stage))
            return
        body = manifest([(file, version.size) for file, version in files.items()])
        ok(self.tool.call("publish", stage, body, f"race-{name}"))
        self.kept.append((f"{self.base}/{name}", files))
        if len(self.kept) > RACE_KEPT:
            self.remove(*self.kept.pop(0))

    def remove(self, path, files):
        """Every file is still exact when its last name goes."""
        for file, version in files.items():
            verify_version(self.reader, f"{path}/{file}", version)
            ok(self.tool.call("unlink", f"{path}/{file}"))
        ok(self.tool.call("rmdir", path))

    def keep_saving(self, end):
        while time.monotonic() < end:
            self.save()

    def close(self):
        for t in {self.tool, self.reader}:
            t.close()


def _settled(c, reader, live, abandoned):
    """What is still to be reclaimed, or None and the numbers of chunks and replicas. Live versions are always complete."""
    scans = reconcile.scan_all(c.volumes())
    found, replicas = {}, 0
    for node, scanned in scans.items():
        for item in scanned["files"]:
            if "chunk" in item:
                replicas += 1
                found.setdefault(item.get("sha256"), {}).setdefault(item["chunk"], set()).add(node)
    chunks = {version.digest(k): content.chunk_length(version.size, k)
              for version in live.values() for k in content.chunks_of(version.size)}
    lost = [digest for digest in chunks if not any(len(nodes) >= 2 for nodes in found.get(digest, {}).values())]
    require(not lost, f"{len(lost)} chunks of live clones and sources have fewer than two valid replicas")
    stage = reader.call("stat", abandoned)
    if stage.ok:
        return "the stage of a dead owner", None
    expect_err(stage, "ENOENT", "stage of a dead owner")
    surplus = sum(map(len, found.values())) - len(chunks)
    if surplus:
        return f"{surplus} surplus chunks", None
    physical, unique = reconcile.physical(scans), sum(chunks.values())
    require(physical <= 3.03 * unique + 32 * MiB, f"{physical} physical bytes for {unique} distinct live bytes")
    info = v2(reader.call("statfs"))
    logical = sum(version.size for version in live.values())
    if (_number(info, 2), _number(info, 4)) != (logical, len(live)) or abs(_number(info, 1) - physical) > 0.01 * physical:
        return f"statfs {info.values} for {physical} physical bytes, {logical} logical bytes and {len(live)} files", None
    return None, {"chunks": len(chunks), "replicas": replicas}


def clone_samples(sources):
    outcomes = Counter()
    overlaps = Counter()
    for source in sources:
        for invoke, ret, outcome in list(source.clones):
            key = outcome if isinstance(outcome, str) else "ok"
            outcomes[key] += 1
            if source.timeline.changed(invoke, ret):
                overlaps[key] += 1
    return outcomes, overlaps


def sufficient_samples(outcomes, overlaps):
    return outcomes["ok"] >= MIN_CLONES and sum(overlaps.values()) >= MIN_OVERLAPS


def clone_races(ctx):
    c, base = ctx.cluster, f"/races-{ctx.seed}"
    setup = c.testee("py", "race-setup")
    ok(setup.call("mkdir", base))
    sources = [Source(f"{base}/source{k}", size, rest, ctx.rng_for(f"race-source{k}"))
               for k, (size, rest) in enumerate(RACE_SOURCES)]
    for source in sources:
        source.replace(setup)
    setup.close()
    inodes = {}
    cloners = parallel([lambda k=k: Cloner(c, base, k, sources, inodes, ctx.rng_for(f"race-cloner{k}")) for k in range(5)])
    writers = parallel([lambda k=k: c.testee("py", f"race-writer{k}", rotate=k) for k in range(len(sources))])
    owner = cloners.pop()
    started = time.monotonic()
    end = started + RACE_RUN_S
    crew = Crew([lambda s=s, t=t: s.keep_changing(t, end) for s, t in zip(sources, writers)]
                + [lambda x=x: x.keep_saving(end) for x in cloners])
    time.sleep(OWNER_STAGES_S)
    _name, abandoned, files = owner.stage(12)
    time.sleep(max(0.0, started + OWNER_KILLED_S - time.monotonic()))
    owner.tool.kill()
    time.sleep(COLLECTOR_STOPS_S - OWNER_KILLED_S)
    if not sufficient_samples(*clone_samples(sources)):
        for cloner in cloners:
            cloner.resample.set()
    try:
        c.pause("gc-1")
        stopped = confirm_stopped(c, "gc-1")
        time.sleep(COLLECTOR_STOPPED_S)
    finally:
        c.resume("gc-1")
    paused_s = time.monotonic() - stopped
    crew.join(RACE_RUN_S + 120)
    for source in sources:
        fault = source.timeline.fault(source.clones)
        require(fault is None, f"clones of {source.path}: {fault}")
    outcomes, overlaps = clone_samples(sources)
    overlapping = sum(overlaps.values())
    need(files and sufficient_samples(outcomes, overlaps),
         f"{outcomes['ok']} successful clones, {overlapping} overlapping attempts ({overlaps['ok']} successful), "
         f"{len(files)} files in the stage of the dead owner")

    live = {source.path: source.current for source in sources}
    for cloner in cloners:
        live.update({f"{path}/{file}": version for path, files in cloner.kept for file, version in files.items()})
        cloner.close()
    owner.reader.close()
    readers = parallel([lambda k=k: c.testee("py", f"race-check{k}", rotate=k) for k in range(4)])
    deadline = time.monotonic() + RECLAIM_WATCHDOG_S
    while True:
        left, counted = _settled(c, readers[0], live, abandoned)
        if left is None:
            break
        need(time.monotonic() < deadline, f"reclamation watchdog expired: {left}")
        time.sleep(1.0)
    settled_s = time.monotonic() - started - RACE_RUN_S

    def verify(k):
        for path in sorted(live)[k::4]:
            verify_version(readers[k], path, live[path])
        readers[k].close()

    parallel([lambda k=k: verify(k) for k in range(4)], 120)
    rc, report, fsck_s = run_fsck(ctx, "races")
    validate_report(report)
    require(rc == 0 and not report["violations"], f"fsck after the clone races: {report['violations'][:3]}")
    checked = {key: report["checked"][key] for key in counted}
    require(checked == counted, f"fsck counted {checked}, the volumes hold {counted}")
    return {"clones": dict(outcomes), "overlapping": overlapping, "overlapping_successes": overlaps["ok"],
            "overlaps_by_outcome": dict(overlaps), "states": sum(len(s.timeline.states) for s in sources),
            "checkpoints": sum(x.count for x in cloners), "collector_stopped_s": paused_s, "settled_s": settled_s,
            "fsck_s": fsck_s, "live": {"files": len(live), **counted}}
