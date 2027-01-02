"""A small KVP server and its data volume for the offline tests: the semantics of interfaces/kvp.md Section 1 in their
simplest form, what the grader can do to a server, and, by name, the mistakes that the checks have to find. Importing
it makes the suites importable."""
from __future__ import annotations

from contextlib import contextmanager, suppress
import json
from math import inf
from pathlib import Path
import random
import socket
import struct
import sys
import threading
import time
from types import SimpleNamespace

from cbtools import kvp
from native_grader.context import TestContext

TESTS = Path(__file__).resolve().parent
SUITES = str(TESTS / "package/tests/suites")
if SUITES not in sys.path:
    sys.path.insert(0, SUITES)
SCHEMA = kvp.Schema.load(TESTS / "package/tests/kvp.json")

MISTAKES = {
    # expiry and capacity
    "lagging clocks": "every second connection sees the time of 20 ms ago",
    "scan of expired keys": "SCAN returns keys that have expired until another operation has touched them",
    "blind sweeper": "expired keys are collected first and deleted later, whatever they hold by then",
    "forgotten versions": "a key that has expired starts again at version 1",
    "overshoot": "a PUT is accepted as long as any space is left",
    "reservation": "a PUT that does not fit takes its bytes for a moment, and then gives them back",
    "old length": "a PUT replaces the length that the value had when the request arrived",
    "late accounting": "the bytes of a value that has expired count until the key is written again",
    # SIGTERM
    "reset": "SIGTERM closes connections without a look at what has not been sent or read",
    "waiting": "SIGTERM waits for the clients to close their connections",
    "forgotten requests": "SIGTERM ends a connection after the response in progress, whatever else has been read",
    "no last sync": "SIGTERM leaves the last writes in the page cache",
    # the log
    "early reads": "other clients see a write while it is being synced",
    "early OK": "a write is answered before it is synced, whatever config.sync says",
    "refused writes in the log": "a PUT is logged before the server knows whether it fits",
    "one lock": "whoever needs the store waits while a write is being synced",
    "barrier": "every response waits until all of the log is synced",
    # recovery
    "forgotten tombstones": "a recovery drops the keys that have expired by then",
    "highest version": "a recovery takes the record with the highest version of a key for the last one",
    "behind the torn record": "a recovery leaves a torn record where it is, and later records follow it",
    "unsynced recovery": "a recovery does not sync what it has read from the page cache",
    "files in memory": "a recovery reads the snapshot and the log completely before it builds the store",
    "room to start": "a server does not start if the volume has no room for another file",
    # snapshots
    "log removed first": "the log is removed before the new snapshot is in its place",
    "too much of the log": "a snapshot removes all of the log, also what was written while it was",
    "uncounted log": "a server counts only what it has logged itself before it takes a snapshot of its own",
    "second copy": "a snapshot takes a copy of all values first",
    "leftover": "the file of a snapshot that has failed stays",
    "counted failure": "snapshots_total counts a snapshot that has failed",
    "hidden failure": "a snapshot that has failed is answered 200",
    "refusals after a failure": "after a snapshot that has failed every write is refused",
    "no index": "the admin stats lack snapshot_index",
}


class Gone(Exception):
    """Ends whatever a server does after SIGKILL or a power loss."""


class Row:
    """A value and when it expires, if it does; or a tombstone, whose value is None, and since when it is one."""

    def __init__(self, version: int, value: bytes | None, at: float | None = None):
        self.version, self.value, self.at = version, value, at


class Volume:
    """A log and a snapshot, as the fault volume of the grader treats files. A record of the log is a key with the
    version, the value and the time of its Row, or None if a power loss has torn it."""

    def __init__(self):
        self.lock = threading.Lock()
        self.log: list[tuple | None] = []
        self.synced = self.log_bytes = 0            # synced: the records of the log that a power loss leaves
        self.snapshot: dict[bytes, tuple] = {}
        self.snapshot_bytes = self.unfinished = 0   # unfinished: the bytes of a snapshot that is being written
        self.never_synced = 0                       # those of removed ones; they take up room until the power is cut
        self.covered = 0                            # the records that a snapshot has replaced
        self.quota, self.filler, self.writes, self.fsyncs = 1 << 34, 0, 0, 0
        self.armed: list | None = None              # op, when, and how many of them are left
        self.armed_hit, self.cut = False, threading.Event()
        self.armed_seen = self.armed_at_ns = 0

    # ------------------------------------------------------------ for the server
    @contextmanager
    def _written_by(self, server: Stub):
        with self.lock:
            if server.dead:
                raise Gone
            self.writes += 1
            yield

    def append(self, server: Stub, record: tuple, durable: bool) -> int | None:
        """The number of the record, counted from the first one ever, or None if the volume is full."""
        with self._written_by(server):
            if _size(record) > self._room():
                return None
            self.log.append(record)
            self.log_bytes += _size(record)
            if durable:
                self.synced = len(self.log)
            return self.covered + len(self.log)

    def ends(self) -> tuple[int, int]:
        """The numbers of the last record that a power loss leaves, and of the last one."""
        with self.lock:
            return self.covered + self.synced, self.covered + len(self.log)

    def fsync(self, server: Stub) -> None:
        self._reach(server, "fsync", "before")
        with self._written_by(server):
            self.synced = len(self.log)
            self.fsyncs += 1
        self._reach(server, "fsync", "after")

    def write_snapshot(self, server: Stub, size: int) -> bool:
        """Write a part of a snapshot, or what the volume has room for. It is synced when all of it has been written."""
        with self._written_by(server):
            fits = min(size, self._room())
            self.unfinished += fits
            return fits == size

    def remove_unfinished(self, server: Stub) -> None:
        with self._written_by(server):
            self.never_synced += self.unfinished
            self.unfinished = 0

    def rename(self, server: Stub, snapshot: dict[bytes, tuple]) -> None:
        """Put the snapshot that has been written in the place of the one before it."""
        self._reach(server, "rename", "before")
        with self._written_by(server):
            self.snapshot, self.snapshot_bytes, self.unfinished = snapshot, _bytes(snapshot), 0
        self._reach(server, "rename", "after")

    def keep(self, server: Stub, first: int, end: int | None = None) -> None:
        """Remove the records of the log in front of `first`, and those from `end` on."""
        with self._written_by(server):
            self.log = self.log[first:end]
            self.log_bytes = sum(map(_size, self.log))
            self.synced = min(max(0, self.synced - first), len(self.log))
            self.covered += first

    def _reach(self, server: Stub, op: str, when: str) -> None:
        """Hold the server here if this is the moment that the grader has chosen, until the power is cut or it chooses
        another one. The operation has failed then, and the server is dead."""
        with self.lock:
            if server.dead:
                raise Gone
            if self.armed is None or self.armed[:2] != [op, when]:
                return
            self.armed_seen += 1
            self.armed[2] -= 1
            if self.armed[2]:
                return
            self.armed_hit, cut = True, self.cut
            self.armed_at_ns = time.monotonic_ns()
        cut.wait()
        raise Gone

    def _room(self) -> int:
        return self.quota - self.filler - self.never_synced - self._occupied()

    def _occupied(self) -> int:
        return self.log_bytes + self.snapshot_bytes + self.unfinished

    # ------------------------------------------------------------ for the grader
    def arm(self, op: str, nth: int, when: str) -> None:
        with self.lock:
            self.armed, self.armed_hit = [op, when, nth], False
            self.armed_seen = self.armed_at_ns = 0
            self._let_go()

    def fill(self, size: int) -> None:
        """Take this much room away, or all that is left (-1)."""
        with self.lock:
            self.filler = size if size >= 0 else self.quota - self._occupied()

    def crash(self, torn: bool, rng: random.Random) -> dict:
        """Lose what has not been synced, or what follows a random part of it and one torn record."""
        with self.lock:
            dirty = len(self.log) - self.synced
            kept = rng.randrange(dirty) if torn and dirty else 0
            del self.log[self.synced + kept:]
            if torn and dirty:
                self.log.append(None)
            self.synced, self.log_bytes = len(self.log), sum(map(_size, self.log))
            self.unfinished = self.never_synced = 0
            self.armed = None
            self._let_go()
        return {"dropped_records": dirty - kept, **self.stats()}

    def _let_go(self) -> None:
        self.cut.set()
        self.cut = threading.Event()

    def stats(self) -> dict:
        with self.lock:
            dirty = sum(map(_size, self.log[self.synced:])) + self.unfinished
            synced = self._occupied() - dirty
            return {"usage_bytes": synced, "allocated_bytes": synced, "dirty_bytes": dirty + self.never_synced,
                    "quota_bytes": self.quota, "writes": self.writes, "fsyncs": self.fsyncs,
                    "armed_hit": self.armed_hit, "armed_at_ns": self.armed_at_ns, "armed_seen": self.armed_seen,
                    "armed_path": "data" if self.armed_hit else ""}

    def du(self) -> str:
        with self.lock:
            return f"{self._occupied()}\t/data\n"


def _size(record: tuple | None) -> int:
    return len(record[0]) + len(record[2] or b"") if record else 0


def _bytes(snapshot: dict[bytes, tuple]) -> int:
    return sum(len(key) + len(value or b"") for key, (_, value, _) in snapshot.items())


class Stub:
    """A server process: one lock for the store, one thread for each connection, and responses that wait, without the
    lock, until the records that they depend on are synced.

    A key expires shift_s after its time, which may be anything within the bounds of the contract, and its tombstone
    goes after retained_s. Every overload-th write is refused, and a PUT takes write_s. A snapshot takes snapshot_s;
    the server takes one of its own when the log holds more than log_limit bytes, and, if it compacts, in a recovery,
    which takes recovery_s besides. With dsync its log needs no fsync."""

    def __init__(self, *mistakes: str, volume: Volume, capacity: int = 1 << 30, sync: str = "always",
                 shift_s: float = 0.0, retained_s: float = inf, overload: int = 0, drain_s: float = 1.0,
                 write_s: float = 0.0, snapshot_s: float = 0.0, log_limit: float = inf, compacts: bool = False,
                 recovery_s: float = 0.0, dsync: bool = False):
        assert set(mistakes) <= set(MISTAKES)
        self.mistakes, self.volume, self.capacity = mistakes, volume, capacity
        self.always = sync == "always" and "early OK" not in mistakes
        self.shift_s, self.retained_s, self.overload, self.drain_s = shift_s, retained_s, overload, drain_s
        self.write_s, self.snapshot_s, self.log_limit = write_s, snapshot_s, log_limit
        self.compacts, self.recovery_s, self.dsync = compacts, recovery_s, dsync
        self.lock, self.syncing = threading.RLock(), threading.Lock()
        self.rows: dict[bytes, Row] = {}
        self.records: dict[bytes, int] = {}     # the number of the last record of each key that has been written
        self.used = self.connections = self.accepted = self.writes = 0
        self.logged = 0                         # bytes that this process has logged since its last snapshot
        self.snapshots = self.copied = 0        # copied: the bytes of a second copy of the values
        self.refusing = False
        self.ready = threading.Event()
        self.dead = False
        self.deadline: float | None = None      # set by SIGTERM
        self.exited_ms: int | None = None
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.addr = "127.0.0.1:%d" % self.listener.getsockname()[1]
        self._in_background(self._run)

    def _in_background(self, work) -> None:
        threading.Thread(target=work, daemon=True).start()

    def close(self) -> None:
        with suppress(OSError):
            self.listener.shutdown(socket.SHUT_RDWR)    # wakes the thread that accepts connections
        self.listener.close()

    def die(self) -> None:
        """SIGKILL. An operation that the volume holds back ends when the volume lets go of it."""
        with self.volume.lock:
            self.dead = True
        self.close()

    def terminate(self) -> None:
        """SIGTERM"""
        self.deadline = time.monotonic() + self.drain_s
        self.close()
        self._in_background(self._exit)

    def _exit(self) -> None:
        while self.connections and ("waiting" in self.mistakes or time.monotonic() < self.deadline):
            time.sleep(0.01)
        if "no last sync" not in self.mistakes:
            with suppress(Gone):
                self._sync()
        self.exited_ms = int(time.time() * 1000)
        self.dead = True

    def _run(self) -> None:
        with suppress(Gone):
            self._recover()
            self.ready.set()
            if not self.always:
                self._in_background(self._sync_later)
            self._accept()

    # ------------------------------------------------------------ the volume
    def _recover(self) -> None:
        volume = self.volume
        if "room to start" in self.mistakes and not volume.write_snapshot(self, 1):
            raise Gone
        volume.remove_unfinished(self)
        volume._reach(self, "read", "before")
        end = volume.log.index(None) if None in volume.log else None
        records = volume.log[:end]
        if end is not None and "behind the torn record" not in self.mistakes:
            volume.keep(self, 0, end)
        rows = {key: Row(*row) for key, row in volume.snapshot.items()}
        for key, *row in records:
            if "highest version" in self.mistakes and key in rows and rows[key].version >= row[0]:
                continue
            rows[key] = Row(*row)
        if "forgotten tombstones" in self.mistakes:
            now = time.monotonic()
            rows = {key: row for key, row in rows.items() if row.value is not None and not self._over(row, now)}
        self.rows = rows
        volume._reach(self, "read", "after")
        self.used = sum(len(key) + len(row.value or b"") for key, row in rows.items())
        self.copied = self.used if "files in memory" in self.mistakes else 0
        time.sleep(self.recovery_s)
        self.copied = 0
        if "unsynced recovery" not in self.mistakes:
            volume.fsync(self)
        if self.compacts and volume.log:
            self._write_snapshot()

    def _sync(self) -> None:
        with self.syncing:
            if self.volume.synced < len(self.volume.log):
                self.volume.fsync(self)

    def _settle(self, record: int) -> None:
        """Return once this record of the log is synced."""
        if self.volume.ends()[0] < record:
            self._sync()

    def _sync_later(self) -> None:
        """config.sync = batch: sync half a second after the first write that needs it, unless SIGTERM comes first."""
        with suppress(Gone):
            while not self.dead and self.deadline is None:
                time.sleep(0.01)
                if self.volume.synced < len(self.volume.log):
                    time.sleep(0.5)
                    if self.deadline is None:
                        self._sync()

    def _write_snapshot(self) -> bool:
        """Replace the log by a snapshot; False if the volume has no room for one."""
        volume = self.volume
        with self.lock:
            snapshot = {key: (row.version, row.value, row.at) for key, row in self.rows.items()}
            count = len(volume.log)
        self.copied = _bytes(snapshot) if "second copy" in self.mistakes else 0
        written = all(self._write_part(_bytes(snapshot) // 4) for _ in range(4))
        self.copied = 0
        if not written:
            if "leftover" not in self.mistakes:
                volume.remove_unfinished(self)
            return False
        volume.fsync(self)
        if "too much of the log" in self.mistakes:
            count = len(volume.log)
        if "log removed first" in self.mistakes:
            volume.keep(self, count)
            volume.rename(self, snapshot)
        else:
            volume.rename(self, snapshot)
            volume.keep(self, count)
        self.logged = 0
        return True

    def _write_part(self, size: int) -> bool:
        time.sleep(self.snapshot_s / 4)
        self.volume._reach(self, "write", "before")
        result = self.volume.write_snapshot(self, size)
        self.volume._reach(self, "write", "after")
        return result

    def snapshot(self) -> tuple[int, dict]:
        """POST /snapshot: the status and the body of the answer."""
        done = self._write_snapshot()
        if done or "counted failure" in self.mistakes:
            self.snapshots += 1
        if not done and "refusals after a failure" in self.mistakes:
            self.refusing = True
        return 200 if done or "hidden failure" in self.mistakes else 507, {"snapshot_index": self.volume.covered}

    # ------------------------------------------------------------ connections
    def _accept(self) -> None:
        while True:
            try:
                sock, _ = self.listener.accept()
            except OSError:
                return
            with self.lock:
                self.connections += 1
                self.accepted += 1
                lag = 0.020 if "lagging clocks" in self.mistakes and self.accepted % 2 else 0.0
            threading.Thread(target=self._serve, args=(sock, lag), daemon=True).start()

    def _serve(self, sock: socket.socket, lag: float) -> None:
        try:
            with sock:
                self._answer(sock, lag)
        except (OSError, Gone):
            pass
        finally:
            with self.lock:
                self.connections -= 1

    def _answer(self, sock: socket.socket, lag: float) -> None:
        buf = bytearray()
        while not self.dead and (self.deadline is None or "waiting" in self.mistakes):
            sock.settimeout(0.05)
            try:
                chunk = sock.recv(1 << 18)
            except TimeoutError:
                continue
            if not chunk:
                return
            buf += chunk
            out = bytearray()
            while True:
                frame, size = kvp.split_frame(SCHEMA, buf)
                if frame is None:
                    break
                del buf[:size]
                message = SCHEMA.message_by_opcode[frame.opcode]
                name = message["name"]
                fields, _ = SCHEMA.decode_fields(message["request"]["fields"], frame.body, 0,
                                                 SCHEMA.flag_names(name, frame.flags))
                status, values = self.execute(name, fields, lag)
                out += SCHEMA.response(name, frame.request_id, status, values)
                if "forgotten requests" in self.mistakes:
                    self._send(sock, out)
                    out = bytearray()
                    if self.deadline is not None:
                        break
            self._send(sock, out)
        if self.dead:
            return
        if "reset" in self.mistakes:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            return
        sock.shutdown(socket.SHUT_WR)
        while time.monotonic() < self.deadline:
            sock.settimeout(0.05)
            try:
                if not sock.recv(1 << 18):
                    return
            except TimeoutError:
                pass

    def _send(self, sock: socket.socket, data: bytearray) -> None:
        view = memoryview(data)
        while view and not self.dead and (self.deadline is None or "waiting" in self.mistakes
                                          or time.monotonic() < self.deadline):
            sock.settimeout(0.05)
            try:
                view = view[sock.send(view[:1 << 16]):]
            except TimeoutError:
                pass

    # ------------------------------------------------------------ the store
    def execute(self, name: str, fields: dict, lag: float = 0.0) -> tuple[str, dict]:
        if name == "HELLO":
            return "OK", {"Version": SCHEMA.version, "Capabilities": fields["Capabilities"] & SCHEMA.caps_mask(),
                          "MaxFrameBytes": SCHEMA.max_frame_bytes, "ServerName": b"stub"}
        old = self.rows.get(fields.get("Key", b""))
        length = len(old.value or b"") if old else 0
        if name == "PUT" and (self.write_s or "old length" in self.mistakes):
            time.sleep(self.write_s)        # lets another connection write the key
        with self.lock:
            if self.dead:
                raise Gone
            status, values = self._execute(name, fields, length, time.monotonic() - lag)
            record = self._shown(name, fields, status) if self.always else 0
            if "one lock" in self.mistakes:
                self._settle(record)
            if (self.logged if "uncounted log" in self.mistakes else self.volume.log_bytes) > self.log_limit:
                self._write_snapshot()
        self._settle(record)
        return status, values

    def _shown(self, name: str, fields: dict, status: str) -> int:
        """The last record of the log that a response depends on."""
        if "early reads" in self.mistakes and (name not in ("PUT", "DELETE") or status != "OK"):
            return 0
        if "barrier" in self.mistakes or name == "STATS" or status == "NO_SPACE":
            return self.volume.ends()[1]
        if name == "SCAN":
            return max((record for key, record in self.records.items() if key >= fields["Start"]
                        and (not fields["End"] or key < fields["End"])), default=0)
        return self.records.get(fields.get("Key"), 0)

    def _execute(self, name: str, fields: dict, length: int, now: float) -> tuple[str, dict]:
        """length: that of the value when the request arrived."""
        if name in ("PUT", "DELETE"):
            self.writes += 1
            if self.overload and self.writes % self.overload == 0:
                return "OVERLOADED", {}
            key = fields["Key"]
            # Schedule the stale scan before the replacement and the blind
            # deletion after it, independent of background thread timing.
            old = self.rows.get(key)
            sweep = (name == "PUT" and "blind sweeper" in self.mistakes
                     and old is not None and self._over(old, now))
            row = self._find(key, now)
            live = row is not None and row.value is not None
            expected = fields.get("ExpectedVersion")
            if expected is not None and expected != (row.version if live else 0):
                return "VERSION_MISMATCH", {}
            if name == "PUT":
                if "old length" not in self.mistakes:
                    length = len(row.value) if live else 0
                status, reply = self._put(fields, row, len(fields["Value"]) - length, now)
                if sweep and status == "OK":
                    self._blind_sweep(key, now)
                return status, reply
            if not live:
                return "NOT_FOUND", {}
            return self._store(fields["Key"], Row(row.version + 1, None, now), -len(row.value))
        if name == "GET":
            row = self.rows.get(fields["Key"])
            if row is None or row.value is None or self._over(row, now):
                return "NOT_FOUND", {}
            return "OK", {"Version": row.version, "Value": row.value}
        if name == "SCAN":
            return "OK", self._scan(fields, now)
        if name == "STATS":
            over = [row for row in self.rows.values() if self._over(row, now)]
            live = sum(row.value is not None for row in self.rows.values()) - len(over)
            used = self.used - (0 if "late accounting" in self.mistakes else sum(len(row.value) for row in over))
            return "OK", {"LiveKeys": live, "UsedBytes": used, "CapacityBytes": self.capacity,
                          "Connections": self.connections}
        return "OK", {}

    def _over(self, row: Row, now: float) -> bool:
        return row.value is not None and row.at is not None and row.at <= now

    def _find(self, key: bytes, now: float) -> Row | None:
        """The row of a key as a write finds it: a tombstone if its time is over, and none once that is reclaimed."""
        row = self.rows.get(key)
        if row is not None and self._over(row, now):
            self.used -= len(row.value)
            row.value = None
            if "forgotten versions" in self.mistakes:
                row.version = 0
        if row is not None and row.value is None and row.at + self.retained_s <= now:
            self.used -= len(key)
            del self.rows[key]
            return None
        return row

    def _put(self, fields: dict, row: Row | None, growth: int, now: float) -> tuple[str, dict]:
        key, ttl_ms = fields["Key"], fields.get("TtlMs")
        new = Row(1 if row is None else row.version + 1, fields["Value"],
                  None if ttl_ms is None else now + ttl_ms / 1000 + self.shift_s)
        growth += len(key) if row is None else 0
        fits = self.used < self.capacity if "overshoot" in self.mistakes else self.used + growth <= self.capacity
        if growth > 0 and not fits:
            if "reservation" in self.mistakes:
                self.used += growth
                self.lock.release()
                time.sleep(0.001)
                self.lock.acquire()
                self.used -= growth
            if "refused writes in the log" in self.mistakes:
                self._log(key, new)
            return "NO_SPACE", {}
        return self._store(key, new, growth)

    def _store(self, key: bytes, row: Row, growth: int) -> tuple[str, dict]:
        if not self._log(key, row):
            return "NO_SPACE", {}
        self.used += growth
        self.rows[key] = row
        return "OK", {"Version": row.version}

    def _log(self, key: bytes, row: Row) -> bool:
        """False if the volume is full."""
        record = (key, row.version, row.value, row.at)
        number = None if self.refusing else self.volume.append(self, record, self.dsync)
        if number is None:
            return False
        self.records[key] = number
        self.logged += _size(record)
        return True

    def _scan(self, fields: dict, now: float) -> dict:
        after = fields["Cursor"]
        found = [key for key in sorted(self.rows) if key >= fields["Start"] and key > after
                 and (not fields["End"] or key < fields["End"]) and self.rows[key].value is not None
                 and ("scan of expired keys" in self.mistakes or not self._over(self.rows[key], now))]
        page = found[:fields["Limit"]]
        return {"Entries": [{"Key": key, "Version": self.rows[key].version, "Value": self.rows[key].value}
                            for key in page],
                "NextCursor": page[-1] if len(found) > len(page) else b""}

    def _blind_sweep(self, key: bytes, now: float) -> None:
        """Delete the row selected before the PUT without checking whether it changed."""
        row = self.rows[key]
        self.used -= len(row.value)
        row.value, row.at = None, now


class Judge:
    """What a verdict uses of the native context."""
    schema, seed = SCHEMA, 1000
    check, fail, wait_until = TestContext.check, TestContext.fail, TestContext.wait_until
    params = {"observability": {"metric_prefix": "kv_", "label_op": "op"}, "admin": {"prefix": "/admin/v1"}}
    cal = {"rate_A": 12000}

    def __init__(self):
        self.notes = {}

    def note(self, name, value):
        self.notes[name] = value


class Context(Judge):
    """What the checks use of the native context, for a server in this process and its volume. rss() replaces the
    memory that the server would take, and out is the directory for evidence."""

    def __init__(self, *mistakes: str, rss=None, out: Path | None = None, **options):
        super().__init__()
        self.mistakes, self.options, self.config = mistakes, options, {}
        self.rss, self.out = rss, out
        self.cal = {**Judge.cal, "capacity_bytes": options.get("capacity", 1 << 30)}
        self.rng = random.Random(self.seed)
        self._deploy()

    def __enter__(self) -> Context:
        return self

    def __exit__(self, *exc) -> None:
        self.power_loss()       # also ends a thread that the volume holds back

    def _deploy(self) -> None:
        self.volume = Volume()
        self._start()
        self.check(self.stub.ready.wait(10), "the stub did not start")

    def _start(self) -> None:
        self.stub = Stub(*self.mistakes, volume=self.volume, **{**self.options, **self.config})

    # ------------------------------------------------------------ the server
    def key(self, name):
        return b"test/" + (name if isinstance(name, bytes) else name.encode())

    def addr(self, service):
        return self.stub.addr

    def connect(self, timeout=10):
        return kvp.connect(SCHEMA, self.stub.addr, timeout=timeout)

    def raw(self, timeout=10):
        return kvp.Conn(SCHEMA, self.stub.addr, timeout=timeout)

    def http(self, service, path, method="GET", timeout=5.0):
        if path == "/readyz":
            return (200 if self.stub.ready.is_set() and not self.stub.dead else 0), b""
        self.check((method, path) == ("POST", "/admin/v1/snapshot"), f"the stub does not know {method} {path}")
        try:
            status, body = self.stub.snapshot()
        except Gone:
            return 0, b""
        return status, json.dumps(body).encode()

    def sut_rss(self):
        return self.rss() if self.rss else self.stub.used + self.stub.copied

    def metric_name(self, suffix):
        return "kv_" + suffix

    def metrics(self):
        return SimpleNamespace(get={"kv_connections": self.stub.connections,
                                    "kv_snapshots_total": self.stub.snapshots}.get)

    def admin_stats(self):
        return {} if "no index" in self.mistakes else {"snapshot_index": self.volume.covered}

    # ------------------------------------------------------------ its deployment
    def redeploy(self, capacity_bytes=None, sync="always"):
        self.power_loss()
        self.config = {"sync": sync} if capacity_bytes is None else {"sync": sync, "capacity": capacity_bytes}
        self._deploy()

    def restart(self, wait_ready=True, timeout=120.0):
        if self.stub.dead:
            self._start()
        self.check(not wait_ready or self.stub.ready.wait(timeout), "the server was not ready in time")
        return 0.0

    def kill_all(self):
        self.stub.die()
        return int(time.time() * 1000)

    def power_loss(self, torn=False):
        self.stub.die()
        return {"n1": self.volume.crash(torn, self.rng)}

    def fs(self, method, path, body=None):
        if path == "/arm":
            self.volume.arm(body["op"], body["nth"], body["when"])
        elif path == "/fill":
            self.volume.fill(body["bytes"])
        else:
            self.check(path == "/stats", f"the stub does not know {method} {path}")
        return self.volume.stats()

    def server_node(self):
        return SimpleNamespace(name="n1")

    def services(self):
        return [(self.server_node(), service) for service in self.running()]

    def running(self):
        return [{"name": "kv", "state": "exited" if self.stub.dead else "running", "pid": id(self.stub), "restarts": 0}]

    def lifecycle(self):
        return []

    def restarts_or_exits(self, since_ms):
        exited = self.stub.exited_ms
        return [] if exited is None else [{"kind": "exit", "detail": "exit_code=0", "time_ms": exited,
                                           "service": "kv", "pid": id(self.stub)}]

    @property
    def cluster(self):
        def signal(name, signal, node, group=False):
            self.stub.die() if signal == "KILL" else self.stub.terminate()
            return {"pid": id(self.stub), "signal": signal, "time_ms": int(time.time() * 1000)}

        return SimpleNamespace(services=lambda node: {node.name: self.running()}, signal=signal)
