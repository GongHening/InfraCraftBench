# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""LEAF suite: protocol-leaf checks through the KVP port (RDT layer 2, root/proto).

Every test here is deterministic (N_seed = 1) and shares one deployment.
"""

from __future__ import annotations

import json
import struct

from cbtools import kvp


def _hello_body(s: kvp.Schema, caps: int, lo: int = 1, hi: int = 1, name: bytes = b"grader") -> bytes:
    return s.request_body("HELLO", {"MinVersion": lo, "MaxVersion": hi, "Capabilities": caps, "ClientName": name})


def _resp(ctx, c: kvp.Conn, what: str) -> kvp.Response:
    try:
        return c.recv_response(timeout=5)
    except TimeoutError:
        ctx.fail(f"{what}: no response within 5 s")
    except kvp.ConnectionClosed:
        ctx.fail(f"{what}: connection closed instead of a response")


def _open(ctx, c: kvp.Conn, what: str) -> None:
    r = c.ping()
    ctx.check(r.ok, f"{what}: the connection should stay open, but PING afterwards got {r.status}")


def _closed(ctx, c: kvp.Conn, what: str) -> None:
    # No deadline is stated for a close, so the grader waits 5000 ms (as for a missing response, _resp).
    ctx.check(c.wait_closed(5.0), f"{what}: the server did not close the connection within 5 s")


def hello_negotiation(ctx):
    """REQ-F1-API-001, API-002: HELLO result, header fields, capability intersection."""
    s = ctx.schema
    all_caps = s.caps_mask()
    cases = [
        ("all capabilities", all_caps, all_caps),
        ("TTL only", s.caps_mask(["TTL"]), s.caps_mask(["TTL"])),
        ("CONDITIONAL and SCAN", s.caps_mask(["CONDITIONAL", "SCAN"]), s.caps_mask(["CONDITIONAL", "SCAN"])),
        ("none", 0, 0),
        ("defined plus reserved bits 10 and 63", all_caps | (1 << 10) | (1 << 63), all_caps),
    ]
    for i, (what, req, want) in enumerate(cases):
        rid = 0x0102030405060708 + i * 0x1111
        with ctx.raw() as c:
            c.send(s.frame(s.opcode["HELLO"], rid, _hello_body(s, req)))
            fr = c.recv_frame(timeout=5)
            ctx.check(fr.magic == s.magic, f"HELLO ({what}): response Magic {fr.magic:#06x}")
            ctx.check(fr.opcode == s.opcode["HELLO"] | 0x80, f"HELLO ({what}): response Opcode {fr.opcode:#04x}")
            ctx.check(fr.request_id == rid, f"HELLO ({what}): RequestId {fr.request_id:#x} not echoed")
            ctx.check(fr.version == 1, f"HELLO ({what}): response header Version {fr.version}")
            ctx.check(fr.flags == 0, f"HELLO ({what}): response Flags {fr.flags:#x}")
            r = s.parse_response(fr)
            ctx.check(r.status == "OK", f"HELLO ({what}) answered {r.status}")
            ctx.check(r["Version"] == 1, f"HELLO ({what}): negotiated Version {r['Version']}")
            ctx.check(r["MaxFrameBytes"] == 2097152, f"HELLO ({what}): MaxFrameBytes {r['MaxFrameBytes']}")
            ctx.check(r["Capabilities"] == want,
                      f"HELLO ({what}): granted {r['Capabilities']:#x}, expected {want:#x}")
            ctx.check(len(r["ServerName"]) <= 64, f"HELLO ({what}): ServerName longer than 64 bytes")
            _open(ctx, c, f"after HELLO ({what})")
    # Header Version of HELLO carries the client's MaxVersion and is accepted whatever it is.
    with ctx.raw() as c:
        c.send(s.frame(s.opcode["HELLO"], 77, _hello_body(s, all_caps, 0, 5), version=5))
        r = _resp(ctx, c, "HELLO 0-5 with header Version 5")
        ctx.check(r.ok and r["Version"] == 1 and r.version == 1,
                  f"HELLO with MinVersion 0, MaxVersion 5: {r.status}, Version {r.fields.get('Version')}, header {r.version}")


def first_frame_not_hello(ctx):
    """REQ-F1-API-005."""
    s = ctx.schema
    unknown = next(o for o in range(0x7F, 0, -1) if o not in s.message_by_opcode)
    cases = [
        ("PING", s.request("PING", 11)),
        ("GET", s.request("GET", 12, {"Key": b"k"})),
        ("STATS", s.request("STATS", 13)),
        (f"undefined opcode {unknown:#04x}", s.frame(unknown, 14, b"")),
        ("opcode with the response bit", s.frame(s.opcode["HELLO"] | 0x80, 15, _hello_body(s, 0))),
    ]
    for what, frame in cases:
        rid = struct.unpack(">Q", frame[4 + 6:4 + 14])[0]
        with ctx.raw() as c:
            c.send(frame)
            r = _resp(ctx, c, f"first frame {what}")
            ctx.check(r.status == "BAD_REQUEST", f"first frame {what}: answered {r.status}, expected BAD_REQUEST")
            ctx.check(r.request_id == rid, f"first frame {what}: RequestId not echoed")
            _closed(ctx, c, f"first frame {what}")


def hello_versions(ctx):
    """REQ-F1-API-008 (and API-001 for a range that includes 1)."""
    s = ctx.schema
    for lo, hi in [(2, 3), (0, 0), (3, 1), (2, 255)]:
        with ctx.raw() as c:
            c.send(s.frame(s.opcode["HELLO"], 21, _hello_body(s, s.caps_mask(), lo, hi), version=hi))
            r = _resp(ctx, c, f"HELLO {lo}-{hi}")
            ctx.check(r.status == "UNSUPPORTED", f"HELLO with versions {lo}-{hi}: answered {r.status}, expected UNSUPPORTED")
            _closed(ctx, c, f"HELLO {lo}-{hi}")
    with ctx.raw() as c:
        r = c.hello(min_version=0, max_version=9)
        ctx.check(r.ok and r["Version"] == 1, f"HELLO 0-9: {r.status}")
        _open(ctx, c, "HELLO 0-9")


def framing_vectors(ctx):
    """REQ-F1-API-002: card vectors, Length semantics, pipelined frames in one segment, fragmentation."""
    s = ctx.schema
    vec = json.loads((ctx.pkg / "task" / "public_tests" / "vectors.json").read_text())

    def unhex(dump: str) -> bytes:
        return bytes.fromhex("".join(line[6:] for line in dump.splitlines()))

    def example(prefix: str) -> bytes:
        return next(unhex(e["hex"]) for e in vec["examples"] if e["title"].startswith(prefix))

    with ctx.raw() as c:
        c.send(example("HELLO request"))
        r = _resp(ctx, c, "card HELLO example")
        ctx.check(r.ok and r.request_id == 1, f"card HELLO example answered {r.status}")
        # Card PUT example: CONDITIONAL with ExpectedVersion 3 on user:42; a fresh key never matches 3.
        c.send(example("PUT user:42"))
        r = _resp(ctx, c, "card PUT example")
        ctx.check(r.request_id == 7 and r.status in ("VERSION_MISMATCH", "OK"),
                  f"card PUT example answered {r.status} (RequestId {r.request_id})")
        c.send(example("Unconditional PUT cfg"))
        r = _resp(ctx, c, "card PUT cfg example")
        ctx.check(r.ok and r.request_id == 8, f"card PUT cfg example answered {r.status}")
    with ctx.connect() as c:
        k = ctx.key("pipe")
        # Three frames in a single write: the server must consume exactly Length bytes per frame.
        data = (s.request("PUT", 101, {"Key": k, "Value": b"v1"}) + s.request("GET", 102, {"Key": k})
                + s.request("PING", 103))
        c.send(data)
        got = {}
        for _ in range(3):
            r = _resp(ctx, c, "three frames in one write")
            got[r.request_id] = r
        ctx.check(set(got) == {101, 102, 103}, f"three frames in one write: RequestIds {sorted(got)}")
        ctx.check(got[101].ok and got[101]["Version"] == 1, f"PUT in batch: {got[101].status}")
        ctx.check(got[103].ok, "PING in batch failed")
        # One frame delivered in single-byte segments.
        frame = s.request("PUT", 104, {"Key": k, "Value": b"fragmented"})
        for b in frame:
            c.send(bytes([b]))
        r = _resp(ctx, c, "fragmented frame")
        ctx.check(r.ok and r.request_id == 104 and r["Version"] in (2, 3), f"fragmented PUT: {r.status}")
        r = c.get(k)
        ctx.check(r.ok and r["Value"] == b"fragmented", f"GET after fragmented PUT: {r.status} {r.fields}")
        # Response layout of every operation decodes exactly (trailing bytes are a failure).
        for name, fields, flags in [("STATS", {}, ()), ("SCAN", {"Start": k, "End": b"", "Limit": 1, "Cursor": b""}, ()),
                                    ("DELETE", {"Key": k}, ())]:
            r = c.call(name, fields, flags)
            ctx.check(r.ok, f"{name}: {r.status}")


def frame_too_large(ctx):
    """REQ-F1-API-006 s1 (oversize → FRAME_TOO_LARGE, close) and s2 (exactly 2 MiB is not FRAME_TOO_LARGE)."""
    s = ctx.schema
    limit = 2097152
    with ctx.connect() as c:
        header_only = s.frame(s.opcode["PUT"], 4242, b"", length_value=s.length_field_value(limit + 1))
        c.send(header_only + b"\x00" * 100)
        r = _resp(ctx, c, "oversized frame")
        ctx.check(r.status == "FRAME_TOO_LARGE", f"Header+Body of {limit + 1} bytes answered {r.status}")
        ctx.check(r.request_id == 4242 and r.opcode == s.opcode["PUT"] | 0x80,
                  f"FRAME_TOO_LARGE response: RequestId {r.request_id}, Opcode {r.opcode:#04x}")
        _closed(ctx, c, "after FRAME_TOO_LARGE")
    with ctx.connect() as c:
        key = ctx.key("max")
        # Header (14) + Key (4 + len) + Value (4 + n) == limit.
        n = limit - 14 - 4 - len(key) - 4
        r = c.call("PUT", {"Key": key, "Value": b"\x5a" * n}, timeout=30)
        ctx.check(r.status != "FRAME_TOO_LARGE",
                  "a request whose Header+Body is exactly 2097152 bytes was answered FRAME_TOO_LARGE")
        ctx.check(r.status == "VALUE_TOO_LARGE", f"exactly 2 MiB PUT (value {n} bytes) answered {r.status}")
        _open(ctx, c, "after the 2 MiB request")


def bad_magic_short_length(ctx):
    """REQ-F1-API-009."""
    s = ctx.schema
    wrong = s.magic ^ 0x5A5A
    with ctx.connect() as c:
        c.send(s.frame(s.opcode["PING"], 5, b"", magic=wrong))
        _closed(ctx, c, "frame with a wrong Magic after HELLO")
    with ctx.raw() as c:
        c.send(s.frame(s.opcode["HELLO"], 5, _hello_body(s, 0), magic=wrong))
        _closed(ctx, c, "HELLO with a wrong Magic")
    for short in (0, 1, 13):
        with ctx.connect() as c:
            c.send(struct.pack(">I", s.length_field_value(short)) + b"\x00" * short)
            _closed(ctx, c, f"Length leaving {short} bytes for the header")


def unknown_opcodes(ctx):
    """REQ-F1-API-004."""
    s = ctx.schema
    unknown = [o for o in range(0x7F, 0, -1) if o not in s.message_by_opcode][:5]
    with ctx.connect() as c:
        for i, op in enumerate(unknown):
            c.send(s.frame(op, 300 + i, b"\x00" * (i * 3)))
            r = _resp(ctx, c, f"opcode {op:#04x}")
            ctx.check(r.status == "UNSUPPORTED", f"undefined opcode {op:#04x} answered {r.status}")
            ctx.check(r.request_id == 300 + i and r.opcode == op | 0x80,
                      f"undefined opcode {op:#04x}: response RequestId/Opcode not echoed")
        _open(ctx, c, "after undefined opcodes")


def malformed_requests(ctx):
    """REQ-F1-API-010: the 'Malformed requests' list of kvp.md, each answered BAD_REQUEST, connection open."""
    s = ctx.schema
    k = ctx.key("m")
    get = s.request_body("GET", {"Key": k})
    cases = [
        ("GET with a truncated body", s.frame(s.opcode["GET"], 401, get[:-1])),
        ("GET with trailing bytes", s.frame(s.opcode["GET"], 402, get + b"\x00")),
        ("GET whose Key length points past the frame", s.frame(s.opcode["GET"], 403, struct.pack(">I", 999) + b"ab")),
        ("PUT with an undefined flag bit", s.frame(s.opcode["PUT"], 404,
                                                   s.request_body("PUT", {"Key": k, "Value": b"v"}), flags=0x8000)),
        ("GET with an undefined flag bit", s.frame(s.opcode["GET"], 405, get, flags=0x0001)),
        ("GET with header Version 2", s.frame(s.opcode["GET"], 406, get, version=2)),
        ("GET with header Version 0", s.frame(s.opcode["GET"], 407, get, version=0)),
        ("a second HELLO", s.frame(s.opcode["HELLO"], 408, _hello_body(s, s.caps_mask()))),
        ("GET opcode with the response bit set", s.frame(s.opcode["GET"] | 0x80, 409, get)),
        ("PUT with an empty Key", s.request("PUT", 410, {"Key": b"", "Value": b"v"})),
        ("GET with an empty Key", s.request("GET", 411, {"Key": b""})),
        ("PUT with TTL flag and TtlMs 0", s.request("PUT", 412, {"Key": k, "Value": b"v", "TtlMs": 0}, ("TTL",))),
        ("SCAN with Limit 0", s.request("SCAN", 413, {"Start": b"", "End": b"", "Limit": 0, "Cursor": b""})),
        ("SCAN with Limit 1001", s.request("SCAN", 414, {"Start": b"", "End": b"", "Limit": 1001, "Cursor": b""})),
        ("SCAN with a 1025-byte Start", s.request("SCAN", 415, {"Start": b"s" * 1025, "End": b"", "Limit": 5,
                                                                "Cursor": b""})),
        ("SCAN with a 1025-byte End", s.request("SCAN", 416, {"Start": b"", "End": b"e" * 1025, "Limit": 5,
                                                              "Cursor": b""})),
        ("SCAN with a 4097-byte Cursor", s.request("SCAN", 417, {"Start": b"", "End": b"", "Limit": 5,
                                                                 "Cursor": b"c" * 4097})),
        ("PING with a body", s.frame(s.opcode["PING"], 418, b"\x00")),
    ]
    with ctx.connect() as c:
        for what, frame in cases:
            rid = struct.unpack(">Q", frame[4 + 6:4 + 14])[0]
            c.send(frame)
            r = _resp(ctx, c, what)
            ctx.check(r.status == "BAD_REQUEST", f"{what}: answered {r.status}, expected BAD_REQUEST")
            ctx.check(r.request_id == rid, f"{what}: RequestId not echoed")
            _open(ctx, c, what)
        r = c.get(k)
        ctx.check(r.status == "NOT_FOUND", f"malformed writes must have no effect, but GET found the key ({r.status})")


def capability_gating(ctx):
    """REQ-F1-API-011."""
    s = ctx.schema
    k = ctx.key("cap")
    with ctx.raw() as c:
        r = c.hello(caps=["SCAN"])
        ctx.check(r.ok, f"HELLO with SCAN only: {r.status}")
        r = c.put(k, b"v", ttl_ms=10_000)
        ctx.check(r.status == "UNSUPPORTED", f"PUT with TTL without the TTL capability: {r.status}")
        r = c.put(k, b"v", expected=0)
        ctx.check(r.status == "UNSUPPORTED", f"PUT with CONDITIONAL without the capability: {r.status}")
        r = c.delete(k, expected=0)
        ctx.check(r.status == "UNSUPPORTED", f"DELETE with CONDITIONAL without the capability: {r.status}")
        r = c.get(k)
        ctx.check(r.status == "NOT_FOUND", f"rejected writes must have no effect; GET answered {r.status}")
        _open(ctx, c, "after UNSUPPORTED")
        r = c.scan(k, b"", 1)
        ctx.check(r.ok, f"SCAN with the SCAN capability granted: {r.status}")
    with ctx.raw() as c:
        r = c.hello(caps=["TTL", "CONDITIONAL"])
        ctx.check(r.ok, f"HELLO without SCAN: {r.status}")
        r = c.scan(b"", b"", 10)
        ctx.check(r.status == "UNSUPPORTED", f"SCAN without the SCAN capability: {r.status}")
        r = c.put(k, b"v", expected=0, ttl_ms=60_000)
        ctx.check(r.ok and r["Version"] == 1, f"PUT with granted capabilities: {r.status}")
        _open(ctx, c, "after SCAN UNSUPPORTED")
        c.delete(k)


def size_limits(ctx):
    """REQ-F1-API-012."""
    k = ctx.key("lim")
    big_key = ctx.key("K" * 1100)[:1025]
    ok_key = ctx.key("k" * 1100)[:1024]
    with ctx.connect() as c:
        for what, r in [("GET", c.get(big_key)), ("PUT", c.put(big_key, b"v")), ("DELETE", c.delete(big_key))]:
            ctx.check(r.status == "KEY_TOO_LARGE", f"{what} with a 1025-byte key: {r.status}")
        _open(ctx, c, "after KEY_TOO_LARGE")
        r = c.put(ok_key, b"v")
        ctx.check(r.ok, f"PUT with a 1024-byte key: {r.status}")
        r = c.put(k, b"x" * (1048576 + 1))
        ctx.check(r.status == "VALUE_TOO_LARGE", f"PUT with a value of 1048577 bytes: {r.status}")
        ctx.check(c.get(k).status == "NOT_FOUND", "a PUT answered VALUE_TOO_LARGE must have no effect")
        _open(ctx, c, "after VALUE_TOO_LARGE")
        r = c.put(k, b"x" * 1048576)
        ctx.check(r.ok, f"PUT with a value of exactly 1048576 bytes: {r.status}")
        r = c.get(k)
        ctx.check(r.ok and len(r["Value"]) == 1048576, f"GET of a 1 MiB value: {r.status}")
        c.delete(k)
        c.delete(ok_key)
