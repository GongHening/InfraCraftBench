"""Checks with concurrent clients, stopped servers and damaged replicas, run against a cluster in memory.

The cluster is correct unless a test names a defect, so each check runs to its end and to its failure.
Run with python3 -B tests/grading/test_concurrent_checks.py."""
import errno
import hashlib
import itertools
import math
import os
from pathlib import Path
import random
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import clonechecks
import content
import datachecks
import helpers
import history
import nschecks
import nsmodel
import workload
from common import Incomplete, Violation
from content import BLOCK
from ltp import Reply

CHUNK, MIB = 1 << 17, 1 << 15  # small files keep the tests fast
SESSION_S = 13.0  # from the death of a client to the end of its session
ATTEMPT_S = 1.2  # how long a client waits for one server
READS = {"hello", "stat", "fstat", "readdir", "pread", "hexread", "statfs"}


class Refused(Exception):
    """A definite error, named by its errno."""


class Clock:
    """Stands in for the time module and runs faster."""

    def __init__(self, speed):
        self.speed = speed

    def monotonic(self):
        return time.monotonic() * self.speed

    def sleep(self, seconds):
        time.sleep(seconds / self.speed)


class ExpiryClock:
    """Advance on client sleeps so real file I/O cannot consume a simulated lease."""
    speed = 1

    def __init__(self):
        self.now = 0.0
        self.lock = threading.Lock()

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        wake = self.now + seconds
        time.sleep(0)  # let concurrent clients schedule overlapping sleeps
        with self.lock:
            self.now = max(self.now, wake)


class File:
    def __init__(self, size=0, layout=()):
        self.size, self.layout, self.writer = size, dict(layout), None


class Handle:
    """An open file. A writer works on a draft and new chunks, which fsync and close make current."""

    def __init__(self, ino, draft=None):
        self.ino, self.draft, self.fresh = ino, draft, {}


class Lattice:
    """The file system. Every request is one step under a lock. The replicas are real files."""

    def __init__(self, root, clock, defect):
        self.clock, self.defect = clock, defect
        self.lock = threading.RLock()
        self.random = random.Random(8)
        self.numbers = itertools.count(4)
        self.tree = nsmodel.State({(): ("d", 1), (".lattice",): ("d", 2), (".lattice", "stage"): ("d", 3)})
        self.files, self.stages, self.published = {}, {}, set()
        self.data, self.creator = {}, {}
        self.clients = []
        self.over = False
        self.volumes = {f"chunk-{k}": root / f"chunk-{k}" for k in range(1, 5)}
        for path in self.volumes.values():
            path.mkdir()

    def do(self, client, op, args):
        if op == "readdir" and self.defect == "pages":
            return self.paged_listing(*args)
        with self.lock:
            if self.over:
                raise RuntimeError("the test has ended")
            self.advance()
            if client.ended:
                raise Refused("ESTALE")
            return getattr(self, "op_" + op)(client, *args) or ()

    def repeat(self, client, op, args):
        """A server executes a request again that another one has answered meanwhile."""
        with self.lock:
            try:
                if op == "close":
                    ino, data = client.closed[int(args[0])]
                    self.files[ino].size, self.files[ino].layout = len(data), {0: self.store(ino, data)}
                else:
                    self.do(client, op, args)
            except Refused:
                pass

    # ---- sessions and stages ----

    def advance(self):
        """End the sessions whose time has come."""
        now = self.clock.monotonic()
        for client in list(self.clients):
            if client.expires <= now:
                self.end(client)

    def end(self, client):
        """End a session. Its handles, leases and stages go in one step."""
        if client.ended:
            return
        client.ended = True
        for fd in list(client.handles):
            self.release(client, fd)
        self.clients.remove(client)
        paths = [path for path, stage in self.stages.items() if stage.owner is client]
        for path in paths:
            if self.defect == "piecewise" and path == paths[-1]:
                # Pause after erasing the last stage's chunks but before unlinking it.
                # A publisher can claim this stage even if its thread runs late.
                chunks = [chunk for kind, ino in self.below(path).values() if kind == "f"
                          for chunk in self.files[ino].layout.values()]
                self.erase(chunks)
            else:
                self.remove(path)

    def below(self, path):
        root = nsmodel.split(path[1:])
        return {entry: node for entry, node in self.tree.entries.items() if entry[:len(root)] == root}

    def remove(self, path):
        """Remove a stage with everything in it."""
        if self.stages.pop(path, None):
            self.tree = self.tree.with_changes(removals=self.below(path))
            self.sweep()

    def release(self, client, fd):
        handle = client.handles.pop(fd)
        if handle.draft:
            self.files[handle.ino].writer = None
        self.sweep()

    def sweep(self):
        """Remove files without a name or a handle and chunks without an owner."""
        needed = {ino for _kind, ino in self.tree.entries.values()}
        needed.update(handle.ino for client in self.clients for handle in client.handles.values())
        for ino in self.files.keys() - needed:
            del self.files[ino]
        if self.defect == "unshared":  # only the file that wrote a chunk counts
            owned = {chunk for chunk, ino in self.creator.items()
                     if ino in self.files and chunk in self.files[ino].layout.values()}
        else:
            owned = {chunk for file in self.files.values() for chunk in file.layout.values()}
        surplus = self.data.keys() - owned
        self.erase(surplus)
        for chunk in surplus:
            del self.data[chunk]

    # ---- chunks ----

    def store(self, ino, data):
        chunk = "%032x" % self.random.getrandbits(128)
        self.data[chunk], self.creator[chunk] = data, ino
        for node in self.random.sample(sorted(self.volumes), 3):
            path = datachecks.replica_file(self.volumes, node, chunk)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        return chunk

    def erase(self, chunks):
        for chunk in chunks:
            for _node, path in datachecks.replica_paths(self.volumes, chunk):
                path.unlink()

    def fetch(self, chunk, verify):
        for _node, path in datachecks.replica_paths(self.volumes, chunk):
            data = path.read_bytes()
            if not verify or data == self.data[chunk]:
                return data
        if self.defect == "zeros":
            return bytes(len(self.data[chunk]))
        raise Refused("EIO")

    def view(self, handle):
        return handle.draft or self.files[handle.ino]

    def piece(self, handle, index, update=False):
        """One chunk as this handle sees it."""
        if index in handle.fresh:
            return handle.fresh[index]
        chunk = self.view(handle).layout.get(index)
        verify = self.defect != "unverified" and not (update and self.defect == "laundering")
        return b"" if chunk is None else self.fetch(chunk, verify)

    def read(self, handle, offset, count):
        end, out = min(self.view(handle).size, offset + count), bytearray()
        while offset < end:
            index, at = divmod(offset, CHUNK)
            size = min(CHUNK - at, end - offset)
            out += self.piece(handle, index)[at:at + size].ljust(size, b"\0")
            offset += size
        return bytes(out)

    def write(self, handle, offset, data):
        fresh, end = {}, offset + len(data)
        for index in range(offset // CHUNK, (end - 1) // CHUNK + 1):
            start = index * CHUNK
            first, last = max(offset - start, 0), min(end - start, CHUNK)
            valid = content.chunk_length(handle.draft.size, index)
            old = self.piece(handle, index, update=True) if first or last < valid else b""
            old = old.ljust(max(valid, last), b"\0")
            fresh[index] = old[:first] + data[start + first - offset:start + last - offset] + old[last:]
        handle.fresh.update(fresh)
        handle.draft.size = max(handle.draft.size, end)
        return (len(data),)

    def commit(self, handle):
        draft, file = handle.draft, self.files[handle.ino]
        for index, data in handle.fresh.items():
            draft.layout[index] = self.store(handle.ino, data)
        handle.fresh = {}
        file.size, file.layout = draft.size, dict(draft.layout)
        self.sweep()

    # ---- requests ----

    def change(self, op, *paths):
        """One operation of the namespace model."""
        (kind, value), self.tree = nsmodel.apply(self.tree, op, [path[1:] for path in paths], next(self.numbers))
        if kind == "err":
            raise Refused(value)
        return value

    def handle(self, client, fd, write=False):
        handle = client.handles.get(int(fd))
        if handle is None or write and not handle.draft:
            raise Refused("EBADF")
        return handle

    def op_hello(self, client):
        return "c", "1"

    def op_mkdir(self, client, path):
        return (self.change("mkdir", path),)

    def op_create(self, client, path):
        ino = self.change("create", path)
        self.files[ino] = File()
        return (ino,)

    def op_unlink(self, client, path):
        self.change("unlink", path)
        self.sweep()

    def op_rmdir(self, client, path):
        self.change("rmdir", path)
        self.stages.pop(path, None)

    def op_rename(self, client, source, target):
        self.change("rename", source, target)
        self.sweep()

    def op_link(self, client, source, target):
        self.change("link", source, target)

    def op_stat(self, client, path):
        ino, kind, nlink = self.change("stat", path)
        return ino, kind, nlink, self.files[ino].size if kind == "f" else 0, 0

    def op_fstat(self, client, fd):
        handle = self.handle(client, fd)
        nlink = sum(node == ("f", handle.ino) for node in self.tree.entries.values())
        return handle.ino, "f", nlink, self.view(handle).size, 0

    def op_readdir(self, client, path):
        return self.listing(self.change("readdir", path))

    @staticmethod
    def listing(rows):
        return (len(rows), *itertools.chain.from_iterable((name.decode(), ino, kind) for name, ino, kind in rows))

    def paged_listing(self, path):
        """Two requests with a cursor between them."""
        with self.lock:
            early = self.change("readdir", path)
        self.clock.sleep(0.05)
        with self.lock:
            late = self.change("readdir", path)
        cursor = early[len(early) // 2][0] if early else b""
        return self.listing([row for row in early if row[0] <= cursor] + [row for row in late if row[0] > cursor])

    def op_open(self, client, path, mode):
        if mode in ("w", "x"):
            try:
                self.op_create(client, path)
            except Refused as exc:
                if mode == "x" or str(exc) != "EEXIST":
                    raise
        ino, kind, _nlink = self.change("stat", path)
        if kind == "d":
            raise Refused("EISDIR")
        file, handle = self.files[ino], Handle(ino)
        if mode != "r":
            if file.writer:
                raise Refused("EBUSY")
            if mode == "w":
                file.size, file.layout = 0, {}
            file.writer = client
            handle.draft = File(file.size, file.layout)
        fd = next(self.numbers)
        client.handles[fd] = handle
        self.sweep()
        return (fd,)

    def op_close(self, client, fd):
        handle = self.handle(client, fd)
        if handle.draft:
            if self.defect == "duplicate":
                client.closed[int(fd)] = handle.ino, self.read(handle, 0, handle.draft.size)
            self.commit(handle)
        self.release(client, int(fd))

    def op_fsync(self, client, fd):
        handle = self.handle(client, fd)
        if handle.draft:
            self.commit(handle)

    def op_truncate(self, client, fd, size):
        handle, size = self.handle(client, fd, write=True), int(size)
        index, kept = divmod(size, CHUNK)
        if size < handle.draft.size:
            cut = {index: self.piece(handle, index, update=True)[:kept]} if kept else {}
            handle.fresh = {k: data for k, data in handle.fresh.items() if k < index} | cut
            handle.draft.layout = {k: chunk for k, chunk in handle.draft.layout.items() if k < index}
        handle.draft.size = size

    def op_hexwrite(self, client, fd, offset, text):
        return self.write(self.handle(client, fd, write=True), int(offset), bytes.fromhex(text))

    def op_pwrite(self, client, fd, offset, count, token):
        data = content.stream(int(token), int(offset), int(count))
        return self.write(self.handle(client, fd, write=True), int(offset), data)

    def op_hexread(self, client, fd, offset, count):
        return (self.read(self.handle(client, fd), int(offset), int(count)).hex() or "-",)

    def op_pread(self, client, fd, offset, count):
        data = self.read(self.handle(client, fd), int(offset), int(count))
        return len(data), hashlib.sha256(data).hexdigest(), data[:32].hex() or "-"

    def op_stage(self, client, parent, name):
        if self.change("stat", parent)[1] != "d":
            raise Refused("ENOTDIR")
        path = f"/.lattice/stage/{next(self.numbers):x}"
        self.change("mkdir", path)
        self.stages[path] = SimpleNamespace(owner=client, target=helpers.join(parent, name))
        return (path,)

    def op_clone(self, client, source, target):
        ino, _kind, _nlink = self.change("stat", source)
        file = self.files[ino]
        if file.writer:
            raise Refused("EBUSY")
        copy = self.change("create", target)
        self.files[copy] = File(file.size, file.layout)
        return (copy,)

    def op_publish(self, client, path, body, token):
        if (path, token) in self.published:
            return
        if path not in self.stages:
            raise Refused("ENOENT")
        target = self.stages[path].target
        if nsmodel.split(target[1:]) in self.tree.entries:
            raise Refused("EEXIST")
        self.change("rename", path, target)
        del self.stages[path]
        if self.defect != "forgetful":
            self.published.add((path, token))

    def op_statfs(self, client):
        stored = sum(path.stat().st_size for root in self.volumes.values() for path in root.glob("chunks/*/*"))
        return 1 << 40, stored, sum(file.size for file in self.files.values()), 0, len(self.files)

    def fsck(self, valid=lambda stored, data: stored == data):
        """Exit status, report and duration, like datachecks.run_fsck."""
        names = {chunk: "/" + "/".join(path) for path, (kind, ino) in self.tree.entries.items() if kind == "f"
                 for chunk in self.files[ino].layout.values()}
        found, violations = {}, []
        for node, root in self.volumes.items():
            for path in root.glob("chunks/*/*"):
                found.setdefault(path.name, {})[node] = path.read_bytes()
        for chunk, stored in found.items():
            for node, data in stored.items():
                if chunk not in names:
                    violations.append({"kind": "orphan_replica", "chunk": chunk, "node": node})
                elif not valid(data, self.data[chunk]):
                    violations.append({"kind": "corrupt_replica", "chunk": chunk, "node": node})
        for chunk, path in names.items():
            count = sum(valid(data, self.data[chunk]) for data in found.get(chunk, {}).values())
            if count == 0:
                violations.append({"kind": "missing_chunk", "chunk": chunk, "path": path})
            elif count == 1:
                violations.append({"kind": "under_replicated", "chunk": chunk, "path": path, "replicas": 1})
        checked = {"inodes": len(self.tree.identities()), "dentries": len(self.tree.entries) - 1,
                   "chunks": len(names), "replicas": sum(map(len, found.values()))}
        report = {"schema": "lattice-fsck-v1", "complete": True, "checked": checked, "violations": violations}
        return int(bool(violations)), report, 0.1


class Client:
    """Stands in for ltp.Testee."""

    def __init__(self, cluster, server):
        self.cluster, self.server = cluster, server % 3
        self.handles, self.closed = {}, {}
        self.expires, self.ended, self.dead = math.inf, False, False
        self.fd = cluster.quiet[0]

    def call(self, op, *args, timeout=16.0, after_send=None):
        now = self.cluster.clock.monotonic
        self.last, invoke = (op, args), now()
        if self.dead:
            return Reply(op, args, invoke, invoke, lost=True)
        if after_send:
            after_send()
        try:
            values = self.cluster.serve(self, op, args)
        except Refused as exc:
            return Reply(op, args, invoke, now(), errname=str(exc), errno=getattr(errno, str(exc)))
        return Reply(op, args, invoke, now(), ok=True, values=[str(value) for value in values])

    def kill(self):
        self.dead = True
        self.expires = self.cluster.clock.monotonic() + (2.0 if self.cluster.fs.defect == "hasty" else SESSION_S)

    def close(self):
        if not self.dead:
            self.dead = True
            with self.cluster.fs.lock:
                self.cluster.fs.end(self)


class Cluster:
    """What the checks use of harness.Cluster: three metadata servers in front of one file system."""

    def __init__(self, root, clock, latency, defect):
        self.clock, self.latency = clock, latency
        self.fs = Lattice(root, clock, defect)
        self.running = {pid: threading.Event() for pid in ("meta-1", "meta-2", "meta-3", *self.fs.volumes, "gc-1")}
        for event in self.running.values():
            event.set()
        self.procs = {pid: SimpleNamespace(status=lambda event=event: "State:\t" + ("S" if event.is_set() else "T"))
                      for pid, event in self.running.items()}
        self.late, self.count = [], 0
        self.quiet = os.pipe()  # nothing ever arrives here

    def shut(self):
        """Stop the threads that a failed check has left behind."""
        with self.fs.lock:
            over, self.fs.over = self.fs.over, True
        if not over:
            for event in self.running.values():
                event.set()
            for fd in self.quiet:
                os.close(fd)

    def testee(self, kind="c", name=None, rotate=None):
        with self.fs.lock:
            self.count += 1
            client = Client(self, self.count if rotate is None else rotate)
            self.fs.clients.append(client)
            return client

    def serve(self, client, op, args):
        """Ask one server after the other. A stopped one gets the request too."""
        while True:
            server = f"meta-{client.server + 1}"
            if op not in READS:
                self.clock.sleep(self.latency)
            if self.running[server].wait(ATTEMPT_S / self.clock.speed):
                return self.fs.do(client, op, args)
            self.late.append((server, client, op, args))
            client.server = (client.server + 1) % 3

    def ids(self, role=""):
        return [pid for pid in self.running if pid.startswith(role)]

    def pause(self, pid):
        self.running[pid].clear()

    kill = pause

    def signal(self, pid, _number):
        self.pause(pid)

    def resume(self, pid):
        self.running[pid].set()
        late, self.late = self.late, []
        if self.fs.defect == "duplicate":
            for server, client, op, args in late:
                if server == pid:
                    self.fs.repeat(client, op, args)
        if self.fs.defect == "impatient":  # the server has heard from nobody for a long time
            with self.fs.lock:
                for client in list(self.fs.clients):
                    self.fs.end(client)

    launch = resume

    def wait_ready(self, *_):
        """Servers are ready at once."""

    require_ready = wait_ready

    def all_alive(self):
        return []

    def volumes(self):
        return self.fs.volumes


class ClusterCase(unittest.TestCase):
    def setUp(self):
        for module, values in (
                (content, {"CHUNK": CHUNK}),
                (datachecks, {"CHUNK": CHUNK, "MiB": MIB, "QUIET_RECLAIM_S": 0}),
                (clonechecks, {"CHUNK": CHUNK, "RACE_SOURCES": ((CHUNK + 16 * BLOCK, 0.4), *[(24 * BLOCK, 0.04)] * 3),
                               "RACE_RUN_S": 16.0, "OWNER_STAGES_S": 1.0, "OWNER_KILLED_S": 2.0,
                               "COLLECTOR_STOPS_S": 3.0, "COLLECTOR_STOPPED_S": 4.0}),
                (nschecks, {"LISTING_ENTRIES": 48, "LISTING_RUN_S": 4.0, "STALL_S": (2.0, 2.5), "STALL_WATCH_S": 0.5,
                            "STALL_SETTLE_S": 0.5})):
            self.patch(mock.patch.multiple(module, **values))
        content.chunk_sha256.cache_clear()  # its results depend on the chunk size
        self.addCleanup(content.chunk_sha256.cache_clear)

    def patch(self, patcher):
        patcher.start()
        self.addCleanup(patcher.stop)

    def cluster(self, defect=None, speed=20, latency=0.002, clock=None):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        cluster = Cluster(Path(directory.name), clock or Clock(speed), latency, defect)
        self.addCleanup(cluster.shut)
        for module in (nschecks, datachecks, clonechecks, helpers, workload):
            self.patch(mock.patch.object(module, "time", cluster.clock))
        return cluster

    def run_check(self, check, defect=None, **options):
        cluster = self.cluster(defect, **options)
        try:
            return check(SimpleNamespace(cluster=cluster, seed=1, rng_for=lambda label: random.Random(f"test:{label}")))
        finally:
            cluster.shut()

    def rejects(self, check, *defects, **options):
        for defect in defects:
            with self.subTest(defect=defect), self.assertRaises(Violation):
                self.run_check(check, defect, **options)


class WholeChecks(ClusterCase):
    """Every check accepts the correct cluster and rejects each defect."""

    def test_listing_isolation(self):
        self.assertGreaterEqual(self.run_check(nschecks.listing_isolation)["distinct"], 10)
        self.rejects(nschecks.listing_isolation, "pages")

    def test_stalled_server(self):
        rounds = self.run_check(nschecks.stalled_server, latency=0.1)["rounds"]
        self.assertEqual({row["victim"] for row in rounds}, {"meta-1", "meta-2", "meta-3"})
        self.rejects(nschecks.stalled_server, "duplicate", "impatient", latency=0.1)

    def test_expiry_race(self):
        result = self.run_check(datachecks.expiry_race, clock=ExpiryClock())
        self.assertEqual(result["published"] + result["refused"], 120)
        self.rejects(datachecks.expiry_race, "hasty", clock=ExpiryClock())
        with self.subTest(defect="piecewise"), self.assertRaisesRegex(Violation, "pread .*EIO"):
            self.run_check(datachecks.expiry_race, "piecewise", clock=ExpiryClock())

    def test_damaged_replicas(self):
        self.assertEqual(self.run_check(datachecks.damaged_replicas)["damaged_chunks"], 12)
        self.rejects(datachecks.damaged_replicas, "unverified", "zeros", "laundering")

    def test_clone_races(self):
        def fsck(ctx, label):
            return ctx.cluster.fs.fsck()

        # Real replica writes and reads must fit in the 16 simulated seconds, even
        # on a busy host. Give both clusters eight wall-clock seconds for the race.
        with mock.patch.object(clonechecks, "run_fsck", fsck):
            result = self.run_check(clonechecks.clone_races, speed=2, latency=0.01)
            self.assertGreaterEqual(result["clones"]["ok"], 50)
            self.assertGreaterEqual(result["overlapping"], 10)
            self.rejects(clonechecks.clone_races, "unshared", speed=2, latency=0.01)

    def test_publication_across_kills(self):
        result = self.run_check(datachecks.publish_exactly_once, speed=100)
        self.assertEqual((result["publishes"], result["killed_in_flight"]), (24, 8))
        self.rejects(datachecks.publish_exactly_once, "forgetful", speed=100)

    def test_planted_damage(self):
        def planted(valid):
            with mock.patch.object(datachecks, "run_fsck", lambda ctx, label: ctx.cluster.fs.fsck(valid)):
                return self.run_check(datachecks.fsck_planted)

        self.assertEqual(planted(lambda stored, data: stored == data)["expected"], 6)
        for blind in (lambda stored, data: len(stored) == len(data), lambda stored, data: data.startswith(stored)):
            with self.assertRaises(Violation):
                planted(blind)

    def test_the_busiest_server(self):
        cluster = self.cluster()
        counts = {"meta-1": itertools.count(500, 10), "meta-2": itertools.count(0, 90)}

        def scrape(pid):
            if pid not in counts:
                raise OSError("connection refused")
            return f'lattice_meta_requests_total{{op="mkdir",code="OK"}} {next(counts[pid])}\n'

        cluster.scrape = scrape
        self.assertEqual(nschecks.busiest_meta(cluster), "meta-2")

    def test_calls_in_flight_at_a_kill(self):
        cluster = self.cluster(latency=0.1)
        cell = workload.CellRun(cluster, "/doomed", 8, "doomed")
        cell.setup()
        _killed, in_flight = nschecks.DoomedCalls(cell, "meta-2").interrupt(0.2)
        self.assertGreaterEqual(in_flight, 1)
        self.assertEqual({row["outcome"] for rows in cell.records.values() for row in rows}, {"ok"})
        cell.walk()
        self.assertTrue(history.check_cells(cell.cells_for_checker())["linearizable"])
        row = next(row for row in cell.records[0] if row["op"] == "stat")
        row["payload"] = (*row["payload"][:2], 99)
        self.assertFalse(history.check_cells(cell.cells_for_checker())["linearizable"])


class StallActors(ClusterCase):
    def actors(self, t, base):
        """Every actor before each of its two operations."""
        for turn in (0, 1):
            for _kind, actor in nschecks.stall_actors(f"{base}{turn}", t):
                actor.setup(t)
                for _ in range(turn):
                    actor.undo(t)
                actor.arm(t)
                yield actor

    def test_a_late_duplicate_is_visible(self):
        cluster = self.cluster("duplicate")
        t = cluster.testee()
        for actor in self.actors(t, "/late"):
            actor.strike(t)
            late = t.last
            actor.settle(t)
            actor.undo(t)
            actor.others(t)
            actor.check(t)
            cluster.fs.repeat(t, *late)
            with self.subTest(late=late), self.assertRaises(Violation):
                actor.check(t)

    def test_a_repeated_request_has_its_first_result(self):
        t = self.cluster().testee()

        def twice(op, *args):
            t.call(op, *args)
            return t.call(op, *args)

        def slow(op, *args):
            return Reply(op, args, 0, 10, errname="ETIMEDOUT", errno=errno.ETIMEDOUT)

        for call in (twice, slow):
            for actor in self.actors(t, f"/{call.__name__}"):
                with self.subTest(path=actor.path), self.assertRaises(Violation):
                    actor.strike(SimpleNamespace(call=call))

    def test_a_session_outlives_the_stall(self):
        def free_leases(fs, resident):
            for file in fs.files.values():
                file.writer = None

        for damage in (None, free_leases, lambda fs, resident: fs.end(resident.t),
                       lambda fs, resident: fs.remove(resident.stage), lambda fs, resident: fs.erase(fs.data)):
            cluster = self.cluster()
            other = cluster.testee()
            other.call("mkdir", "/base")
            resident = nschecks.Resident(cluster, "/base", 0)
            resident.check(other)
            if damage is None:
                resident.finish(other)
                continue
            damage(cluster.fs, resident)
            with self.assertRaises(Violation):
                resident.check(other)

    def test_calls_caught_by_a_stop(self):
        replies = [None] + [Reply("stat", (), invoke, ret, ok=True) for invoke, ret in ((1, 5), (1, 2), (3.5, 6))]
        self.assertEqual(nschecks.calls_caught(replies, 3), 2)


class CloneOutcome(ClusterCase):
    def test_what_is_left_to_reclaim(self):
        cluster = self.cluster()
        fs, t = cluster.fs, cluster.testee()
        version = content.Version(5, CHUNK + 9000)
        helpers.write_tokened(t, "/source", version.size, version.token)
        stage = t.call("stage", "/", "saved").values[0]
        clone = t.call("clone", "/source", f"{stage}/file").payload()
        t.call("publish", stage, "{}", "once")
        live = {"/source": version, "/saved/file": version}

        def left(abandoned="/.lattice/stage/none"):
            return clonechecks._settled(cluster, t, live, abandoned)

        self.assertEqual(left(), (None, {"chunks": 2, "replicas": 6}))
        self.assertIn("dead owner", left("/saved")[0])
        extra = fs.store(0, content.stream(9, 0, 2 * BLOCK))
        self.assertIn("surplus", left()[0])
        fs.erase([extra])
        fs.files[clone].size -= 1
        self.assertIn("statfs", left()[0])
        for _node, path in datachecks.replica_paths(fs.volumes, fs.files[clone].layout[0])[1:]:
            path.unlink()
        with self.assertRaisesRegex(Violation, "fewer than two"):
            left()


class Observations(ClusterCase):
    """Verdicts about observations written down by hand."""

    @staticmethod
    def entries(*names):
        return frozenset((name.encode(), 7, "f") for name in names)

    def log(self, name, *changes):
        log = nschecks.EntryLog(name)
        for invoke, ret, *names in changes:
            before, after = log.states[-1], self.entries(*names)
            log.change(SimpleNamespace(invoke=invoke, ret=ret), before - after, after - before)
        return log

    def test_listings_need_a_common_order(self):
        mover = self.log("w0", (1, 2, "!w0-1"), (3, 4, "~w0-2"))
        old, new = [self.entries("!w0-1")], [self.entries("~w0-2")]
        for listings in ([], [(3.2, 3.6, old), (3.2, 3.6, new)], [(3.5, 3.6, old), (3.55, 9, new)], [(0, 1.5, [frozenset()])]):
            self.assertIsNone(nschecks.listing_fault(listings, [mover]))
        for listings, reason in (([(3.2, 3.6, [old[0] | new[0]])], "mixture"),
                                 ([(3.2, 3.6, [frozenset()])], "no instant"),
                                 ([(5, 6, old)], "no instant"),
                                 ([(2.2, 2.6, new)], "no instant"),
                                 ([(3.2, 3.6, new), (3.7, 3.8, old)], "no instant")):
            self.assertIn(reason, nschecks.listing_fault(listings, [mover]))
        both = [self.log("w0", (1, 2, "!w0-1")), self.log("w1", (1, 2, "!w1-1"))]
        first, second = [self.entries("!w0-1"), frozenset()], [frozenset(), self.entries("!w1-1")]
        self.assertIsNone(nschecks.listing_fault([(1.2, 1.8, first)], both))
        self.assertIn("opposite", nschecks.listing_fault([(1.2, 1.8, first), (1.2, 1.8, second)], both))
        # The second entry of a client without the first one it created.
        pair = self.log("w0", (1, 2, "~w0-1"), (2, 3, "~w0-1", "!w0-2"))
        self.assertIn("mixture", nschecks.listing_fault([(1, 3, [self.entries("!w0-2")])], [pair]))

    def test_listed_entries(self):
        static = [(b"e0", 5, "f"), (b"e1", 6, "f")]
        logs = [nschecks.EntryLog("w0"), nschecks.EntryLog("w1")]
        moved = (b"~w1-3", 9, "d")
        self.assertEqual(nschecks.owned_entries((*static, moved), static, logs), [frozenset(), frozenset([moved])])
        for rows in (static[:1], [*static, static[1]], [static[0], (b"e1", 7, "f")], [*static, (b"~w7-1", 9, "f")],
                     [*static, moved, moved]):
            with self.assertRaises(Violation):
                nschecks.owned_entries(rows, static, logs)

    def test_clones_need_a_common_order(self):
        first, second = (64, ("a",)), (96, ("b",))
        source = clonechecks.Timeline()
        for state, invoke, ret in ((first, 0, 1), ("EBUSY", 4, 5), (second, 8, 9), ("ENOENT", 12, 13)):
            source.enter(state, invoke, ret)
        self.assertIsNone(source.fault([(2, 3, first), (4.5, 4.6, first), (4.4, 6, "EBUSY"), (8.5, 8.6, second),
                                        (8.5, 8.7, "EBUSY"), (12.5, 20, "ENOENT")]))
        for clones, reason in (([(6, 7, first)], "no instant"), ([(10, 11, "EBUSY")], "no instant"),
                               ([(2, 3, second)], "no instant"), ([(2, 3, "ENOENT")], "no instant"),
                               ([(4.2, 4.3, "EBUSY"), (4.5, 4.6, first)], "older state"),
                               ([(8.2, 8.3, second), (8.5, 8.6, "EBUSY")], "older state")):
            self.assertIn(reason, source.fault(clones))
        calls = (2, 3), (4.5, 4.6), (7, 8), (9.5, 11)
        self.assertEqual([source.changed(*call) for call in calls], [False, True, True, False])

    def test_the_stage_of_a_dead_owner(self):
        def seen(name=None):
            return Reply("stat", (), 0, 1, ok=name is None, errname=name, errno=1)

        self.assertTrue(datachecks.stage_exists(seen(), 30))
        self.assertFalse(datachecks.stage_exists(seen("ENOENT"), 12))
        for reply, after in ((seen("ENOENT"), 5), (seen("EIO"), 12), (seen("ETIMEDOUT"), 12)):
            with self.assertRaises(Violation):
                datachecks.stage_exists(reply, after)

    def test_versions(self):
        rng = random.Random(5)
        version = content.Version(77, 2 * content.CHUNK + 999)
        data = bytearray(content.stream(77, 0, version.size))
        for _ in range(12):
            if rng.random() < 0.3:
                size = rng.randint(1, len(data))
                version = version.truncated(size)
                del data[size:]
            else:
                at, patch = rng.randint(0, len(data)), rng.randbytes(rng.choice((1, BLOCK, content.CHUNK)))
                version = version.patched(at, patch)
                data[at:at + len(patch)] = patch
            self.assertEqual(version.read(0, version.size), bytes(data))
            digests = tuple(hashlib.sha256(data[k:k + content.CHUNK]).hexdigest() for k in range(0, len(data), content.CHUNK))
            self.assertEqual(version.key(), (len(data), digests))

    def test_a_contract_failure_counts_before_missing_evidence(self):
        def fail(error):
            raise error

        self.assertEqual(helpers.parallel([lambda: 1, lambda: 2]), [1, 2])
        with self.assertRaises(Violation):
            helpers.parallel([lambda: fail(Incomplete("lost")), lambda: fail(Violation("wrong")), lambda: 1])
        waiting = threading.Event()
        with self.assertRaisesRegex(Incomplete, "watchdog"):
            helpers.parallel([waiting.wait], timeout=0.05)
        waiting.set()


if __name__ == "__main__":
    unittest.main()
