# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Batches of prepared requests, for checks that send far more than one request at a time."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import struct
import time

from cbtools import kvp
from native_grader.context import Inconclusive

IN_FLIGHT = 128      # spec Section 5: requests in flight on one connection
RESPONSE_S = 5.0     # spec Section 3: the bound for a response where no requirement gives one
RETRY_S = 0.1        # OVERLOADED is definite and retriable (kvp.md Section 5)
HEAD = struct.Struct(">IHBBHQH")     # Length, Magic, Version, Opcode, Flags, RequestId, and Status in a response
REQUEST_ID = slice(10, 18)


class Shape:
    """Requests that differ only in their key. Encoding each of them through the schema would take the grader longer
    than the server takes to answer it. The RequestId of a request is its place in the batch, from 1.

    A PUT with a TTL is prepared without its last field, TtlMs; with_ttl() adds it at the moment of sending."""

    def __init__(self, schema, message: str, key_bytes: int, value: bytes | None = None, expected: int | None = None,
                 ttl: bool = False):
        marker = b"\xee" * key_bytes
        fields = {"Key": marker, "Value": value, "ExpectedVersion": expected, "TtlMs": 0}
        flags = [name for name, used in (("CONDITIONAL", expected is not None), ("TTL", ttl)) if used]
        frames = [schema.request(message, 1 + i, fields, flags) for i in range(IN_FLIGHT)]
        at = frames[0].index(marker)
        self.front = [frame[:at] for frame in frames]
        self.back = frames[0][at + key_bytes:len(frames[0]) - (8 if ttl else 0)]

    def batch(self, keys) -> list[bytes]:
        """One request for each of at most 128 keys."""
        return [front + key + self.back for front, key in zip(self.front, keys)]


def with_ttl(requests: list[bytes], ttl_ms: int) -> bytes:
    return struct.pack(">Q", ttl_ms).join([*requests, b""])


class Channel:
    """One connection that sends a batch at once and then waits for all of its responses."""

    def __init__(self, ctx):
        self.ctx, self.schema = ctx, ctx.schema
        self.conn = ctx.connect(timeout=30)
        self.sock = self.conn.sock
        done = self.schema.response("PUT", 0, "OK", {"Version": 0})     # as long as that to a DELETE
        self.done_bytes, self.done_length = len(done), done[:4]

    def __enter__(self) -> "Channel":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def close(self) -> None:
        self.conn.close()

    def exchange(self, data: bytes, count: int) -> tuple[float, bytearray, list[tuple[int, float]]]:
        """Send count requests. Returns when they were sent, the bytes of the responses, and for every read how many
        bytes had arrived after it and the time."""
        sent = time.monotonic()
        self.sock.settimeout(RESPONSE_S)
        self.sock.sendall(data)
        buf, reads, end, missing = bytearray(), [], 0, count
        while missing:
            self.sock.settimeout(max(0.001, sent + RESPONSE_S - time.monotonic()))
            try:
                chunk = self.sock.recv(1 << 20)
            except TimeoutError:
                raise TimeoutError(f"{missing} of {count} responses missing 5000 ms after the requests were sent") from None
            if not chunk:
                raise ConnectionError(f"the server closed a connection with {missing} requests in flight")
            buf += chunk
            reads.append((len(buf), time.monotonic()))
            end, missing = self._step(buf, end, missing)
        self.ctx.check(end == len(buf), f"more bytes than the {count} responses to {count} requests")
        return sent, buf, reads

    def _step(self, buf: bytearray, end: int, missing: int) -> tuple[int, int]:
        """Step over the responses that have arrived completely."""
        # The usual case, writes that succeeded, without a look at every response.
        whole = min((len(buf) - end) // self.done_bytes, missing)
        if whole and self._equally_long(buf, end, whole):
            end, missing = end + whole * self.done_bytes, missing - whole
        while missing and len(buf) - end >= 4:
            length = self.schema.payload_len_from_field(int.from_bytes(buf[end:end + 4], "big"))
            self.ctx.check(4 + length >= HEAD.size, "a response that is too short for a header and a Status")
            if len(buf) - end < 4 + length:
                break
            end, missing = end + 4 + length, missing - 1
        return end, missing

    def _equally_long(self, buf: bytearray, start: int, count: int) -> bool:
        stop = start + count * self.done_bytes
        return all(buf[start + i:stop:self.done_bytes].count(byte) == count for i, byte in enumerate(self.done_length))

    def _all_done(self, buf: bytearray, count: int) -> bool:
        """Whether requests 1 to count were writes and all of them have succeeded."""
        size = self.done_bytes
        ok = self.schema.status_code["OK"]
        return (len(buf) == count * size and self._equally_long(buf, 0, count)
                and buf[18::size].count(ok >> 8) == count and buf[19::size].count(ok & 255) == count
                and set(buf[17::size]) == set(range(1, count + 1)))

    def statuses(self, buf: bytearray, requests: list[bytes]) -> list[str]:
        """The status name of the response to each of the requests."""
        found, end = {}, 0
        while end < len(buf):
            length, _, _, _, _, rid, status = HEAD.unpack_from(buf, end)
            found[rid] = self.schema.status_name.get(status, f"UNKNOWN({status})")
            end += 4 + self.schema.payload_len_from_field(length)
        ids = [int.from_bytes(request[REQUEST_ID], "big") for request in requests]
        self.ctx.check(sorted(found) == sorted(ids), "the responses do not carry the RequestIds of the requests")
        return [found[rid] for rid in ids]

    def responses(self, buf: bytearray, reads: list[tuple[int, float]]):
        """Every response with the time by which it had arrived."""
        view, end, at = memoryview(buf), 0, 0
        while end < len(buf):
            frame, size = kvp.split_frame(self.schema, view[end:])
            end += size
            while reads[at][0] < end:
                at += 1
            yield reads[at][1], self.schema.parse_response(frame)

    def write(self, requests: list[bytes], data: bytes | None = None) -> tuple[float, list[bytes]]:
        """Send writes that nothing may prevent from succeeding (data: their bytes, if they are not complete).
        Returns when the last response had arrived, and the requests that were answered OVERLOADED: they have had no
        effect and are to be sent again."""
        _, buf, reads = self.exchange(b"".join(requests) if data is None else data, len(requests))
        arrived = reads[-1][1]
        if self._all_done(buf, len(requests)):
            return arrived, []
        refused = []
        for request, status in zip(requests, self.statuses(buf, requests)):
            if status == "INTERNAL":
                raise Inconclusive("INTERNAL leaves open whether a write took effect")
            self.ctx.check(status in ("OK", "OVERLOADED"), f"a write that nothing prevents was answered {status}")
            if status == "OVERLOADED":
                refused.append(request)
        if refused:
            time.sleep(RETRY_S)
        return arrived, refused

    def write_all(self, requests: list[bytes], data: bytes | None = None) -> float:
        """write() until every request has succeeded, for requests that are complete."""
        arrived, refused = self.write(requests, data)
        while refused:
            arrived, refused = self.write(refused)
        return arrived


def run_all(jobs) -> list:
    """Call functions at the same time, each in its own thread; the first exception among them is raised."""
    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        return [future.result() for future in [pool.submit(job) for job in jobs]]


def batches(items: list, size: int = IN_FLIGHT) -> list[list]:
    return [items[i:i + size] for i in range(0, len(items), size)]
