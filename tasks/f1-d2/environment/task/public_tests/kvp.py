# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""KVP codec and client, driven only by a materialized ``kvp.json``.

The grader, the public tests and the generator (byte-level examples in the
interface card) all use this module, so the three cannot drift apart. It must
stay stdlib-only: public tests run it inside the tester container with a bare
``python3``.
"""

from __future__ import annotations

import json
import os
import socket
import struct
import time
from dataclasses import dataclass
from typing import Any, Callable

_INT = {"uint8": ">B", "uint16": ">H", "uint32": ">I", "uint64": ">Q"}
_INT_MAX = {"uint8": 0xFF, "uint16": 0xFFFF, "uint32": 0xFFFFFFFF, "uint64": 0xFFFFFFFFFFFFFFFF}


class DecodeError(ValueError):
    """The bytes do not form a valid message under the schema."""


class ConnectionClosed(ConnectionError):
    """The peer closed the connection (EOF) before a full frame arrived."""


class Schema:
    """A loaded kvp.json."""

    def __init__(self, doc: dict[str, Any]):
        self.doc = doc
        fr = doc["framing"]
        self.version: int = doc["version"]
        self.magic: int = next(h["value"] for h in fr["header"] if h["name"] == "Magic")
        self.length_includes_itself: bool = fr["lengthField"]["includesItself"]
        self.max_frame_bytes: int = fr["maxFrameBytes"]
        self.header_bytes: int = fr["headerBytes"]
        self.response_bit: int = fr["responseOpcodeBit"]
        self.limits: dict[str, int] = doc["limits"]
        self.messages: dict[str, dict[str, Any]] = {m["name"]: m for m in doc["messages"]}
        self.opcode: dict[str, int] = {m["name"]: m["opcode"] for m in doc["messages"]}
        self.message_by_opcode: dict[int, dict[str, Any]] = {m["opcode"]: m for m in doc["messages"]}
        self.status_code: dict[str, int] = {s["name"]: s["code"] for s in doc["statusCodes"]}
        self.status_name: dict[int, str] = {s["code"]: s["name"] for s in doc["statusCodes"]}
        self.statuses: dict[str, dict[str, Any]] = {s["name"]: s for s in doc["statusCodes"]}
        self.capability_bit: dict[str, int] = {c["name"]: c["bit"] for c in doc["capabilities"]}
        self.error_body: list[dict[str, Any]] = doc["errorBody"]

    @classmethod
    def load(cls, path: str | os.PathLike[str]) -> "Schema":
        with open(path, "rb") as f:
            return cls(json.load(f))

    # -- capabilities -------------------------------------------------------
    def caps_mask(self, names: list[str] | None = None) -> int:
        names = list(self.capability_bit) if names is None else names
        mask = 0
        for n in names:
            mask |= 1 << self.capability_bit[n]
        return mask

    def flag_mask(self, message: str, flags: list[str] | tuple[str, ...]) -> int:
        defined = {f["name"]: f["mask"] for f in self.messages[message]["request"]["flags"]}
        mask = 0
        for f in flags:
            mask |= defined[f]
        return mask

    def flag_names(self, message: str, mask: int) -> set[str]:
        return {f["name"] for f in self.messages[message]["request"]["flags"] if mask & f["mask"]}

    # -- framing -------------------------------------------------------------
    def length_field_value(self, payload_len: int) -> int:
        """Value of the Length field for a Header+Body of ``payload_len`` bytes."""
        return payload_len + 4 if self.length_includes_itself else payload_len

    def payload_len_from_field(self, length_value: int) -> int:
        return length_value - 4 if self.length_includes_itself else length_value

    def frame(self, opcode: int, request_id: int, body: bytes = b"", flags: int = 0,
              version: int | None = None, magic: int | None = None,
              length_value: int | None = None) -> bytes:
        """Build a raw frame. Overrides exist so tests can build invalid frames."""
        version = self.version if version is None else version
        magic = self.magic if magic is None else magic
        header = struct.pack(">HBBHQ", magic, version, opcode, flags, request_id)
        payload = header + body
        if length_value is None:
            length_value = self.length_field_value(len(payload))
        return struct.pack(">I", length_value) + payload

    # -- bodies -------------------------------------------------------------
    def encode_fields(self, specs: list[dict[str, Any]], values: dict[str, Any],
                      flag_names: set[str] | frozenset[str] = frozenset()) -> bytes:
        out = bytearray()
        for spec in specs:
            cond = spec.get("presentIf")
            if cond is not None and cond not in flag_names:
                continue
            name, typ = spec["name"], spec["type"]
            if name not in values:
                raise KeyError(f"missing field {name}")
            v = values[name]
            if typ in _INT:
                out += struct.pack(_INT[typ], v)
            elif typ == "bytes":
                if isinstance(v, str):
                    v = v.encode()
                out += struct.pack(">I", len(v)) + bytes(v)
            elif typ == "array":
                out += struct.pack(">I", len(v))
                for item in v:
                    out += self.encode_fields(spec["items"], item)
            else:
                raise ValueError(f"unknown type {typ}")
        return bytes(out)

    def decode_fields(self, specs: list[dict[str, Any]], buf: bytes, off: int = 0,
                      flag_names: set[str] | frozenset[str] = frozenset()) -> tuple[dict[str, Any], int]:
        vals: dict[str, Any] = {}
        for spec in specs:
            cond = spec.get("presentIf")
            if cond is not None and cond not in flag_names:
                continue
            name, typ = spec["name"], spec["type"]
            if typ in _INT:
                size = struct.calcsize(_INT[typ])
                if off + size > len(buf):
                    raise DecodeError(f"truncated {name}")
                (vals[name],) = struct.unpack_from(_INT[typ], buf, off)
                off += size
            elif typ == "bytes":
                if off + 4 > len(buf):
                    raise DecodeError(f"truncated length of {name}")
                (n,) = struct.unpack_from(">I", buf, off)
                off += 4
                if off + n > len(buf):
                    raise DecodeError(f"truncated {name}")
                vals[name] = bytes(buf[off:off + n])
                off += n
            elif typ == "array":
                if off + 4 > len(buf):
                    raise DecodeError(f"truncated count of {name}")
                (n,) = struct.unpack_from(">I", buf, off)
                off += 4
                items = []
                for _ in range(n):
                    item, off = self.decode_fields(spec["items"], buf, off)
                    items.append(item)
                vals[name] = items
            else:
                raise ValueError(f"unknown type {typ}")
        return vals, off

    def request_body(self, message: str, fields: dict[str, Any], flags: list[str] | tuple[str, ...] = ()) -> bytes:
        return self.encode_fields(self.messages[message]["request"]["fields"], fields, set(flags))

    def request(self, message: str, request_id: int, fields: dict[str, Any] | None = None,
                flags: list[str] | tuple[str, ...] = (), version: int | None = None) -> bytes:
        body = self.request_body(message, fields or {}, flags)
        return self.frame(self.opcode[message], request_id, body, self.flag_mask(message, flags), version)

    def error_fields(self, status: str) -> list[dict[str, Any]]:
        """Message, then the status's own fields if it has any (NOT_LEADER: LeaderHint)."""
        return self.error_body + self.statuses.get(status, {}).get("errorFields", [])

    def response(self, message: str, request_id: int, status: str = "OK",
                 fields: dict[str, Any] | None = None, error_message: bytes = b"") -> bytes:
        """Build a response frame (used for card examples and stub servers)."""
        body = struct.pack(">H", self.status_code[status])
        if status == "OK":
            body += self.encode_fields(self.messages[message]["response"]["fields"], fields or {})
        else:
            body += self.encode_fields(self.error_fields(status), {"Message": error_message, **(fields or {})})
        return self.frame(self.opcode[message] | self.response_bit, request_id, body)

    def parse_response(self, frame: "Frame") -> "Response":
        if frame.magic != self.magic:
            raise DecodeError(f"bad magic {frame.magic:#06x}")
        if not frame.opcode & self.response_bit:
            raise DecodeError(f"response opcode {frame.opcode:#04x} lacks the response bit")
        req_opcode = frame.opcode & ~self.response_bit & 0xFF
        msg = self.message_by_opcode.get(req_opcode)
        if len(frame.body) < 2:
            raise DecodeError("response body shorter than Status")
        (code,) = struct.unpack_from(">H", frame.body, 0)
        status = self.status_name.get(code, f"UNKNOWN({code})")
        if status == "OK":
            if msg is None:
                raise DecodeError(f"OK response for unknown opcode {req_opcode:#04x}")
            fields, off = self.decode_fields(msg["response"]["fields"], frame.body, 2)
        else:
            fields, off = self.decode_fields(self.error_fields(status), frame.body, 2)
        if off != len(frame.body):
            raise DecodeError(f"{len(frame.body) - off} trailing bytes in response")
        return Response(message=msg["name"] if msg else None, status=status, code=code,
                        fields=fields, request_id=frame.request_id, flags=frame.flags,
                        version=frame.version, opcode=frame.opcode)


@dataclass
class Frame:
    magic: int
    version: int
    opcode: int
    flags: int
    request_id: int
    body: bytes
    length_value: int


@dataclass
class Response:
    message: str | None
    status: str
    code: int
    fields: dict[str, Any]
    request_id: int
    flags: int
    version: int
    opcode: int
    latency_s: float = 0.0

    @property
    def ok(self) -> bool:
        return self.status == "OK"

    def __getitem__(self, k: str) -> Any:
        return self.fields[k]


def split_frame(schema: Schema, data: bytes) -> tuple[Frame | None, int]:
    """Parse one frame from the front of ``data``; returns (frame, consumed) or (None, 0)."""
    if len(data) < 4:
        return None, 0
    (lv,) = struct.unpack_from(">I", data, 0)
    plen = schema.payload_len_from_field(lv)
    if plen < schema.header_bytes:
        raise DecodeError(f"frame payload length {plen} shorter than header")
    if len(data) < 4 + plen:
        return None, 0
    magic, version, opcode, flags, rid = struct.unpack_from(">HBBHQ", data, 4)
    body = bytes(data[4 + schema.header_bytes:4 + plen])
    return Frame(magic, version, opcode, flags, rid, body, lv), 4 + plen


class Conn:
    """A blocking client connection with explicit RequestId control.

    It is deliberately low level: tests need to send invalid frames, pipeline
    many requests and observe connection closure precisely.
    """

    def __init__(self, schema: Schema, addr: str, timeout: float = 10.0):
        host, port = addr.rsplit(":", 1)
        self.schema = schema
        self.addr = addr
        self.timeout = timeout
        self.sock = socket.create_connection((host, int(port)), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()
        self.next_id = 1
        self.granted_caps = 0
        self.closed_by_peer = False

    # -- raw io ----------------------------------------------------------------
    def send(self, data: bytes) -> None:
        self.sock.sendall(data)

    def recv_frame(self, timeout: float | None = None) -> Frame:
        deadline = time.monotonic() + (self.timeout if timeout is None else timeout)
        while True:
            frame, used = split_frame(self.schema, self.buf)
            if frame is not None:
                del self.buf[:used]
                return frame
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"no complete frame from {self.addr}")
            self.sock.settimeout(remaining)
            chunk = self.sock.recv(1 << 20)
            if not chunk:
                self.closed_by_peer = True
                raise ConnectionClosed(f"{self.addr} closed the connection")
            self.buf += chunk

    def recv_response(self, timeout: float | None = None) -> Response:
        return self.schema.parse_response(self.recv_frame(timeout))

    def wait_closed(self, timeout: float = 5.0) -> bool:
        """True if the peer closes the connection (EOF or RST) within ``timeout``.

        Frames that arrive first are discarded.
        """
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            self.sock.settimeout(remaining)
            try:
                chunk = self.sock.recv(1 << 20)
            except socket.timeout:
                return False
            except (ConnectionResetError, BrokenPipeError):
                return True
            if not chunk:
                return True

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    def __enter__(self) -> "Conn":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # -- requests --------------------------------------------------------------
    def alloc_id(self) -> int:
        rid = self.next_id
        self.next_id += 1
        return rid

    def call(self, message: str, fields: dict[str, Any] | None = None,
             flags: list[str] | tuple[str, ...] = (), timeout: float | None = None) -> Response:
        rid = self.alloc_id()
        t0 = time.monotonic()
        self.send(self.schema.request(message, rid, fields, flags))
        resp = self.recv_response(timeout)
        resp.latency_s = time.monotonic() - t0
        if resp.request_id != rid:
            raise DecodeError(f"expected RequestId {rid}, got {resp.request_id}")
        return resp

    def pipeline(self, reqs: list[tuple[str, dict[str, Any], tuple[str, ...]]],
                 timeout: float | None = None) -> list[Response]:
        """Send all requests back to back, then collect responses by RequestId."""
        ids = []
        out = bytearray()
        for message, fields, flags in reqs:
            rid = self.alloc_id()
            ids.append(rid)
            out += self.schema.request(message, rid, fields, flags)
        self.send(bytes(out))
        got: dict[int, Response] = {}
        while len(got) < len(ids):
            r = self.recv_response(timeout)
            if r.request_id in got or r.request_id not in ids:
                raise DecodeError(f"unexpected RequestId {r.request_id}")
            got[r.request_id] = r
        return [got[i] for i in ids]

    def hello(self, caps: list[str] | None = None, min_version: int = 1, max_version: int = 1,
              name: bytes = b"infracraftbench") -> Response:
        rid = self.alloc_id()
        frame = self.schema.frame(self.schema.opcode["HELLO"], rid,
                                  self.schema.request_body("HELLO", {
                                      "MinVersion": min_version, "MaxVersion": max_version,
                                      "Capabilities": self.schema.caps_mask(caps), "ClientName": name}),
                                  version=max_version)
        self.send(frame)
        r = self.recv_response()
        if r.ok:
            self.granted_caps = r["Capabilities"]
        return r

    # -- convenience -----------------------------------------------------------
    def get(self, key: bytes) -> Response:
        return self.call("GET", {"Key": key})

    def put(self, key: bytes, value: bytes, expected: int | None = None, ttl_ms: int | None = None,
            session: tuple[int, int] | None = None) -> Response:
        """session = (ClientId, Seq) sets the SESSION flag (F1-D4 and deeper)."""
        flags = []
        fields: dict[str, Any] = {"Key": key, "Value": value}
        if expected is not None:
            flags.append("CONDITIONAL")
            fields["ExpectedVersion"] = expected
        if ttl_ms is not None:
            flags.append("TTL")
            fields["TtlMs"] = ttl_ms
        if session is not None:
            flags.append("SESSION")
            fields["ClientId"], fields["Seq"] = session
        return self.call("PUT", fields, tuple(flags))

    def delete(self, key: bytes, expected: int | None = None, session: tuple[int, int] | None = None) -> Response:
        flags = []
        fields: dict[str, Any] = {"Key": key}
        if expected is not None:
            flags.append("CONDITIONAL")
            fields["ExpectedVersion"] = expected
        if session is not None:
            flags.append("SESSION")
            fields["ClientId"], fields["Seq"] = session
        return self.call("DELETE", fields, tuple(flags))

    def scan(self, start: bytes = b"", end: bytes = b"", limit: int = 1000, cursor: bytes = b"") -> Response:
        return self.call("SCAN", {"Start": start, "End": end, "Limit": limit, "Cursor": cursor})

    def scan_all(self, start: bytes = b"", end: bytes = b"", limit: int = 1000,
                 max_pages: int = 1_000_000) -> tuple[list[dict[str, Any]], list[Response]]:
        entries: list[dict[str, Any]] = []
        pages: list[Response] = []
        cursor = b""
        for _ in range(max_pages):
            r = self.scan(start, end, limit, cursor)
            pages.append(r)
            if not r.ok:
                break
            entries.extend(r["Entries"])
            cursor = r["NextCursor"]
            if not cursor:
                break
        return entries, pages

    def stats(self) -> Response:
        return self.call("STATS")

    def ping(self) -> Response:
        return self.call("PING")


def connect(schema: Schema, addr: str, caps: list[str] | None = None, timeout: float = 10.0) -> Conn:
    """Connect and complete HELLO; raises if HELLO is not OK."""
    c = Conn(schema, addr, timeout)
    r = c.hello(caps)
    if not r.ok:
        c.close()
        raise RuntimeError(f"HELLO to {addr} failed: {r.status}")
    return c


class LeaderConn(Conn):
    """A connection to the leader of a replicated service (F1-D4 and deeper) for a test written against
    one server (ladder inheritance, spec §1). NOT_LEADER is definite (kvp.md Section 1.10): a request
    answered with it had no effect, so `call` and `pipeline` move the connection to LeaderHint (or to
    the node `relocate()` names when the hint is empty), complete HELLO with the same capabilities and
    resend those requests, for up to `deadline` seconds. Raw frames (`send`) are not redirected."""

    def __init__(self, schema: Schema, addr: str, caps: list[str] | None, timeout: float,
                 relocate: Callable[[], str], deadline: float = 30.0):
        super().__init__(schema, addr, timeout)
        self.caps, self.relocate, self.deadline = caps, relocate, deadline
        self.redirects = 0

    def _move(self, hint: bytes) -> None:
        self.redirects += 1
        h = hint.decode(errors="replace")
        if not h:
            time.sleep(0.1)
        self.close()
        Conn.__init__(self, self.schema, h or self.relocate(), self.timeout)
        r = self.hello(self.caps)
        if not r.ok:
            raise RuntimeError(f"HELLO to {self.addr} failed: {r.status}")

    def call(self, message: str, fields: dict[str, Any] | None = None,
             flags: list[str] | tuple[str, ...] = (), timeout: float | None = None) -> Response:
        end = time.monotonic() + self.deadline
        while True:
            r = super().call(message, fields, flags, timeout)
            if r.status != "NOT_LEADER" or time.monotonic() > end:
                return r
            self._move(r.fields.get("LeaderHint", b""))

    def pipeline(self, reqs: list[tuple[str, dict[str, Any], tuple[str, ...]]],
                 timeout: float | None = None) -> list[Response]:
        out = super().pipeline(reqs, timeout)
        for i, r in enumerate(out):
            if r.status == "NOT_LEADER":  # resent one at a time, in order; call() moves to the leader
                out[i] = self.call(*reqs[i], timeout=timeout)
        return out


def leader_connect(schema: Schema, addr: str, relocate: Callable[[], str], caps: list[str] | None = None,
                   timeout: float = 10.0) -> LeaderConn:
    """Connect to a node of a replicated service and complete HELLO; see LeaderConn."""
    c = LeaderConn(schema, addr, caps, timeout, relocate)
    r = c.hello(caps)
    if not r.ok:
        c.close()
        raise RuntimeError(f"HELLO to {addr} failed: {r.status}")
    return c


def hexdump(data: bytes, width: int = 16) -> str:
    """Card-style hex dump: offset, then bytes in pairs."""
    lines = []
    for off in range(0, len(data), width):
        chunk = data[off:off + width]
        lines.append(f"{off:04x}  " + " ".join(f"{b:02x}" for b in chunk))
    return "\n".join(lines)


class ClusterClient:
    """A client of a replicated F1 service (F1-D4 and deeper) over every node of the endpoints file.

    It follows the family retry rule (kvp.md Section 5): NOT_LEADER is definite, so the request goes to
    LeaderHint (or the next node when the hint is empty); TIMEOUT, UNAVAILABLE, a closed connection or
    a response timeout leave the outcome open, so read-only requests and session writes are resent to
    the next node
    (session writes with the same ClientId and Seq) until a definite answer arrives or `deadline`
    seconds pass. Writes are session writes unless `sessions=False`. `call` returns the definite
    response, or raises TimeoutError; `last` records where and after how many attempts it came."""

    INDEFINITE = ("TIMEOUT", "UNAVAILABLE")

    def __init__(self, schema: Schema, addrs: list[str], timeout: float = 1.0, deadline: float = 15.0,
                 client_id: int | None = None, sessions: bool = True, first: int = 0):
        import random
        self.schema, self.addrs, self.timeout, self.deadline = schema, list(addrs), timeout, deadline
        self.sessions = sessions
        self.client_id = client_id or (random.getrandbits(64) | 1)
        self.seq = 0
        self.target = first % len(self.addrs)
        self.conn: Conn | None = None
        self.last: dict[str, Any] = {}

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    def _move(self, hint: bytes = b"") -> None:
        self.close()
        h = hint.decode(errors="replace")
        self.target = self.addrs.index(h) if h in self.addrs else (self.target + 1) % len(self.addrs)

    def call(self, message: str, fields: dict[str, Any] | None = None, flags: tuple[str, ...] = (),
             write: bool = False, session: tuple[int, int] | None = None) -> Response:
        fields, flags = dict(fields or {}), tuple(flags)
        if write and self.sessions:
            if session is None:
                self.seq += 1
                session = (self.client_id, self.seq)
            fields["ClientId"], fields["Seq"] = session
            flags = flags + ("SESSION",)
        end = time.monotonic() + self.deadline
        attempts = redirects = 0
        while time.monotonic() < end:
            attempts += 1
            try:
                if self.conn is None:
                    self.conn = connect(self.schema, self.addrs[self.target], timeout=self.timeout)
                r = self.conn.call(message, fields, flags, timeout=self.timeout)
            except (OSError, DecodeError, RuntimeError):
                self._move()
                time.sleep(0.05)
                continue
            if r.status == "NOT_LEADER":
                redirects += 1
                self._move(r.fields.get("LeaderHint", b""))
                if not r.fields.get("LeaderHint"):
                    time.sleep(0.05)
                continue
            if r.status in self.INDEFINITE and (write and self.sessions or not write):
                self._move()   # this node may be cut off from the others: try the next one (FAQ-16)
                time.sleep(0.05)
                continue
            if r.status == "OVERLOADED":
                time.sleep(0.1)
                continue
            self.last = {"node": self.addrs[self.target], "attempts": attempts, "redirects": redirects,
                         "session": session}
            return r
        self.last = {"node": None, "attempts": attempts, "redirects": redirects, "session": session}
        raise TimeoutError(f"{message}: no definite answer within {self.deadline:.0f} s ({attempts} attempts)")

    def get(self, key: bytes) -> Response:
        return self.call("GET", {"Key": key})

    def put(self, key: bytes, value: bytes, expected: int | None = None, ttl_ms: int | None = None,
            session: tuple[int, int] | None = None) -> Response:
        flags, fields = [], {"Key": key, "Value": value}
        if expected is not None:
            flags.append("CONDITIONAL")
            fields["ExpectedVersion"] = expected
        if ttl_ms is not None:
            flags.append("TTL")
            fields["TtlMs"] = ttl_ms
        return self.call("PUT", fields, tuple(flags), write=True, session=session)

    def delete(self, key: bytes, expected: int | None = None, session: tuple[int, int] | None = None) -> Response:
        flags, fields = [], {"Key": key}
        if expected is not None:
            flags.append("CONDITIONAL")
            fields["ExpectedVersion"] = expected
        return self.call("DELETE", fields, tuple(flags), write=True, session=session)

    def __enter__(self) -> "ClusterClient":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
