# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""A client that writes until its connection ends, and knows what has to be in the store afterwards."""

from __future__ import annotations

from collections import deque
import random
import struct
import time

from native_grader.context import Inconclusive

from _bulk import RETRY_S, batches

DEPTH = 4               # PUTs in flight, each of another key
RESPONSE_S = 10.0       # twice the bound of spec Section 3, since a snapshot keeps the volume busy meanwhile


class Writer:
    """A client with keys of its own, connected inside a `with` block. A value follows from the number of its key and
    its version, so that no value has to be kept."""

    def __init__(self, ctx, keys: range, size: int):
        self.ctx, self.size = ctx, size
        self.block = random.Random(ctx.seed).randbytes(size + 4096)
        self.versions = dict.fromkeys(keys, 0)      # the last ones that are known to be in effect
        self.in_flight: dict[int, int] = {}         # RequestId: number of the key
        self.acknowledged: list[float] = []         # the time of each OK
        self.refused = 0                            # PUTs answered NO_SPACE

    def __enter__(self) -> Writer:
        self.conn = self.ctx.connect(timeout=30)
        return self

    def __exit__(self, *exc) -> None:
        self.conn.close()

    @staticmethod
    def key(i: int) -> bytes:
        return b"s%015d" % i

    def value(self, i: int, version: int) -> bytes:
        at = (7 * i + 131 * version) % 4096
        return struct.pack(">II", i, version) + self.block[at:at + self.size - 8]

    def write(self, keys=None, may_be_full: bool = False) -> bool:
        """PUT the next version of each of these keys (default: all), in this order. False if the connection ended
        before the last response."""
        waiting = deque(self.versions if keys is None else keys)
        try:
            while waiting or self.in_flight:
                while waiting and len(self.in_flight) < DEPTH:
                    self._send(waiting.popleft())
                again = self._receive(may_be_full)
                if again is not None:
                    waiting.append(again)
        except ConnectionError:
            return False
        return True

    def _send(self, i: int) -> None:
        request_id = self.conn.alloc_id()
        self.in_flight[request_id] = i
        self.conn.sock.settimeout(RESPONSE_S)
        self.conn.send(self.ctx.schema.request(
            "PUT", request_id, {"Key": self.key(i), "Value": self.value(i, self.versions[i] + 1)}))

    def _receive(self, may_be_full: bool) -> int | None:
        """Take one response. Returns the key if its PUT was answered OVERLOADED and has to be sent again."""
        r = self.conn.recv_response(timeout=RESPONSE_S)
        self.ctx.check(r.request_id in self.in_flight, "a response with the RequestId of no request in flight")
        if r.status == "INTERNAL":
            raise Inconclusive("INTERNAL leaves open whether a write took effect")
        i = self.in_flight.pop(r.request_id)
        if r.ok:
            self.versions[i] += 1
            self.ctx.check(r["Version"] == self.versions[i], f"PUT {self.versions[i]} of a key was answered version "
                                                             f"{r['Version']}")
            self.acknowledged.append(time.monotonic())
        elif r.status == "NO_SPACE" and may_be_full:
            self.refused += 1
        else:
            self.ctx.check(r.status == "OVERLOADED", f"a PUT that nothing prevents was answered {r.status}")
            time.sleep(RETRY_S)
            return i
        return None

    def verify(self, when: str) -> None:
        """Every key holds the last PUT that was acknowledged or that an earlier call has found, or the one that was in
        flight when the connection ended. What is found now has to stay (REQ-F1-REC-005)."""
        unknown = set(self.in_flight.values())
        with self.ctx.connect(timeout=30) as c:
            for some in batches(list(self.versions), 8):
                for i, r in zip(some, c.pipeline([("GET", {"Key": self.key(i)}, ()) for i in some])):
                    last, found = self.versions[i], r["Version"] if r.ok else r.status
                    self.ctx.check(found == last or (i in unknown and found == last + 1),
                                   f"{when}, GET of {self.key(i)!r} found {found}; the last version acknowledged or "
                                   f"read was {last}" + (", and one more PUT was in flight" if i in unknown else ""))
                    self.ctx.check(r["Value"] == self.value(i, found),
                                   f"{when}, {self.key(i)!r} does not hold the value of its version {found}")
                    self.versions[i] = found
        self.in_flight.clear()
