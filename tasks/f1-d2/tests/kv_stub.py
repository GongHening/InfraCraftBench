"""A small KVP server for the offline tests: the semantics of interfaces/kvp.md Section 1 in their simplest form, and,
by name, the mistakes that the checks have to find. Importing it makes the suites importable."""
from __future__ import annotations

from pathlib import Path
import socket
import struct
import sys
import threading
import time
from types import SimpleNamespace

from cbtools import kvp
from native_grader.context import TestContext

TESTS = Path(__file__).resolve().parent
sys.path.insert(0, str(TESTS / "package/tests/suites"))
SCHEMA = kvp.Schema.load(TESTS / "package/tests/kvp.json")

MISTAKES = {
    "lagging clocks": "every second connection sees the time of 20 ms ago",
    "scan of expired keys": "SCAN returns keys that have expired until another operation has touched them",
    "blind sweeper": "expired keys are collected first and deleted later, whatever they hold by then",
    "forgotten versions": "a key that has expired starts again at version 1",
    "overshoot": "a PUT is accepted as long as any space is left",
    "reservation": "a PUT that does not fit takes its bytes for a moment, and then gives them back",
    "old length": "a PUT replaces the length that the value had when the request arrived",
    "late accounting": "the bytes of a value that has expired count until the key is written again",
    "reset": "SIGTERM closes connections without a look at what has not been sent or read",
    "waiting": "SIGTERM waits for the clients to close their connections",
    "forgotten requests": "SIGTERM ends a connection after the response in progress, whatever else has been read",
}


class Row:
    def __init__(self, version: int, value: bytes | None, expires: float | None = None):
        self.version, self.value, self.expires = version, value, expires    # a tombstone has the value None


class Stub:
    """One lock for the store and one thread for each connection. A key expires shift_s after its time, which may be
    anything within the bounds of the contract; every overload-th write is refused."""

    def __init__(self, *mistakes: str, capacity: int = 1 << 30, shift_s: float = 0.0, overload: int = 0,
                 drain_s: float = 1.0):
        assert set(mistakes) <= set(MISTAKES)
        self.mistakes, self.capacity, self.shift_s = mistakes, capacity, shift_s
        self.overload, self.writes, self.drain_s = overload, 0, drain_s
        self.lock = threading.Lock()
        self.rows: dict[bytes, Row] = {}
        self.used = self.connections = 0
        self.accepted = 0
        self.deadline: float | None = None      # set by SIGTERM
        self.exited_ms: int | None = None
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.addr = "127.0.0.1:%d" % self.listener.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def __enter__(self) -> "Stub":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def close(self) -> None:
        self.listener.close()

    def clear(self, capacity: int) -> None:
        with self.lock:
            self.rows, self.used, self.capacity = {}, 0, capacity

    def terminate(self) -> None:
        self.deadline = time.monotonic() + self.drain_s
        self.close()
        threading.Thread(target=self._exit, daemon=True).start()

    def _exit(self) -> None:
        while self.connections and ("waiting" in self.mistakes or time.monotonic() < self.deadline):
            time.sleep(0.01)
        self.exited_ms = int(time.time() * 1000)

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
        except OSError:
            pass
        finally:
            with self.lock:
                self.connections -= 1

    def _answer(self, sock: socket.socket, lag: float) -> None:
        buf = bytearray()
        while self.deadline is None or "waiting" in self.mistakes:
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
        while view and (self.deadline is None or "waiting" in self.mistakes or time.monotonic() < self.deadline):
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
        if "old length" in self.mistakes and name == "PUT":
            time.sleep(0)       # let another connection write the key
        with self.lock:
            now = time.monotonic() - lag
            if name in ("PUT", "DELETE"):
                self.writes += 1
                if self.overload and self.writes % self.overload == 0:
                    return "OVERLOADED", {}
                # Fix the interleaving: select the expired key before the PUT and sweep it after the write.
                sweep = False
                if name == "PUT" and "blind sweeper" in self.mistakes:
                    candidate = self.rows.get(fields["Key"])
                    sweep = candidate is not None and self._over(candidate, now)
                row = self._expire(fields["Key"], now)
                live = row is not None and row.value is not None
                expected = fields.get("ExpectedVersion")
                if expected is not None and expected != (row.version if live else 0):
                    return "VERSION_MISMATCH", {}
                if name == "DELETE":
                    if not live:
                        return "NOT_FOUND", {}
                    self.used -= len(row.value)
                    row.version, row.value, row.expires = row.version + 1, None, None
                    return "OK", {"Version": row.version}
                if "old length" not in self.mistakes:
                    length = len(row.value) if live else 0
                reply = self._put(fields, row, len(fields["Value"]) - length, now)
                if sweep and reply[0] == "OK":
                    self._blind_sweep(fields["Key"])
                return reply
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
        return row.expires is not None and row.expires <= now

    def _expire(self, key: bytes, now: float) -> Row | None:
        """The row of a key, which is a tombstone if its time is over."""
        row = self.rows.get(key)
        if row is not None and self._over(row, now):
            self.used -= len(row.value)
            row.value = row.expires = None
            if "forgotten versions" in self.mistakes:
                row.version = 0
        return row

    def _put(self, fields: dict, row: Row | None, growth: int, now: float) -> tuple[str, dict]:
        growth += len(fields["Key"]) if row is None else 0
        fits = self.used < self.capacity if "overshoot" in self.mistakes else self.used + growth <= self.capacity
        if growth > 0 and not fits:
            if "reservation" in self.mistakes:
                self.used += growth
                self.lock.release()
                time.sleep(0.001)
                self.lock.acquire()
                self.used -= growth
            return "NO_SPACE", {}
        if row is None:
            row = self.rows[fields["Key"]] = Row(0, None)
        self.used += growth
        ttl_ms = fields.get("TtlMs")
        row.version, row.value = row.version + 1, fields["Value"]
        row.expires = None if ttl_ms is None else now + ttl_ms / 1000 + self.shift_s
        return "OK", {"Version": row.version}

    def _scan(self, fields: dict, now: float) -> dict:
        after = fields["Cursor"]
        found = [key for key in sorted(self.rows) if key >= fields["Start"] and key > after
                 and (not fields["End"] or key < fields["End"]) and self.rows[key].value is not None
                 and ("scan of expired keys" in self.mistakes or not self._over(self.rows[key], now))]
        page = found[:fields["Limit"]]
        return {"Entries": [{"Key": key, "Version": self.rows[key].version, "Value": self.rows[key].value}
                            for key in page],
                "NextCursor": page[-1] if len(found) > len(page) else b""}

    def _blind_sweep(self, key: bytes) -> None:
        """Remove a previously selected key without rechecking its version or expiry."""
        row = self.rows[key]
        self.used -= len(row.value)
        row.value = row.expires = None


class Context:
    """What the checks use of the native context, for a server in this process."""
    schema, seed = SCHEMA, 1000
    check, fail = TestContext.check, TestContext.fail
    params = {"observability": {"metric_prefix": "kv_", "label_op": "op"}}
    cal = {"rate_A": 24000}

    def __init__(self, stub: Stub, **fields):
        self.stub, self.notes = stub, {}
        self.rss = lambda: 100 << 20
        if stub is not None:
            self.cal = {**self.cal, "capacity_bytes": stub.capacity}
        self.__dict__.update(fields)

    def note(self, name, value):
        self.notes[name] = value

    def key(self, name):
        return b"test/" + name.encode()

    def addr(self, service):
        return self.stub.addr

    def connect(self, timeout=10):
        return kvp.connect(SCHEMA, self.stub.addr, timeout=timeout)

    def redeploy(self, capacity_bytes):
        self.stub.clear(capacity_bytes)

    def sut_rss(self):
        return self.rss()

    def metric_name(self, suffix):
        return "kv_" + suffix

    def metrics(self):
        return SimpleNamespace(get={"kv_connections": self.stub.connections}.get)

    def services(self):
        return [(self.server_node(), service) for service in self.running()]

    def running(self):
        return [{"name": "kv", "state": "running", "pid": 7, "restarts": 0}]

    def lifecycle(self):
        return []

    def server_node(self):
        return SimpleNamespace(name="n1")

    def restarts_or_exits(self, since_ms):
        exited = self.stub.exited_ms
        return [] if exited is None else [{"kind": "exit", "detail": "exit_code=0", "time_ms": exited,
                                           "service": "kv", "pid": 7}]

    def signal(self, name, signal, node):
        self.stub.terminate()
        return {"pid": 7, "signal": signal, "time_ms": int(time.time() * 1000)}

    @property
    def cluster(self):
        return SimpleNamespace(services=lambda node: {node.name: self.running()}, signal=self.signal)
