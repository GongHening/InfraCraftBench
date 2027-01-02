# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""SIGTERM while every kind of client is connected."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import contextlib
import random
import select
import socket
import time

from cbtools import kvp

from _b2_fault_helpers import open_many
from _b2_wire import Wire, poll, wait_to
from _common import Slowloris
from _shutdown import EXIT_MS, signal_running, wait_for_exits
from d2_checks import bytes_read

IDLE, SLOW = 300, 10            # connections that never have a request in flight
STALLED = 8                     # clients that never read, and ...
STALLED_GETS = 64               # ... what they ask for: far more than a connection may have waiting (REQ-F1-RES-003)
LATE = 2                        # clients that read nothing until ...
RESUME_S = 1.2                  # ... this long after SIGTERM
LATE_GETS = 12
ACTIVE = 8                      # clients that keep this many requests in flight until the connection ends
AHEAD = 32
WINDOW = 1 << 16                # receive buffer of these clients: what they do not read stays with the server
LARGE, MEDIUM = 1 << 20, 1 << 16


def stalled_clients(ctx):
    """REQ-F1-OPS-002: neither clients that do nothing nor clients that never stop keep the server from exiting in
    time, and a client that reads gets every response to what the server has read, whatever the others do."""
    rng = random.Random(ctx.seed)
    medium, large = (ctx.key("medium"), rng.randbytes(MEDIUM)), (ctx.key("large"), rng.randbytes(LARGE))
    # Closing the connections, which comes first at the end, also ends the threads that read from them.
    with ThreadPoolExecutor(max_workers=ACTIVE + LATE) as pool, contextlib.ExitStack() as cleanup:
        with Wire(ctx) as c:
            for key, value in (medium, large):
                c.put(key, value)
        for c in open_many(ctx, IDLE):
            cleanup.callback(c.close)
        cleanup.callback(Slowloris(ctx, SLOW).start().close)

        def client(entry) -> Client:
            made = Client(ctx, *entry)
            cleanup.callback(made.close)
            return made

        stalled = [client(large) for _ in range(STALLED)]
        late = [client(large) for _ in range(LATE)]
        active = [client(medium) for _ in range(ACTIVE)]
        for one in stalled:
            one.ask(STALLED_GETS)
        for one in late:
            one.ask(LATE_GETS)
        for one in stalled + late:
            one.answered_first()
        busy = [pool.submit(one.keep_asking) for one in active]
        # Each reader has received a complete response and replenished its pipeline.
        # Its throughput before shutdown is diagnostic only.
        ctx.check(poll(lambda: all(one.sent > AHEAD for one in active)
                       or any(future.done() for future in busy), 10.0), "an active client made no progress before SIGTERM")
        ctx.note("active_before_signal", [len(one.answered) for one in active])
        ctx.check(not any(future.done() for future in busy), "a connection ended before SIGTERM")
        for one in late:
            one.count_read()

        running = [(node, svc) for node, svc in ctx.services() if svc["state"] == "running"]
        signalled = time.monotonic()
        sent, exits = signal_running(ctx, running)

        def resume(one):
            wait_to(signalled + RESUME_S)
            one.read_to_the_end()

        reading = busy + [pool.submit(resume, one) for one in late]

        try:
            wait_for_exits(ctx, sent, exits, EXIT_MS)
        finally:
            for one in stalled + late + active:
                one.deadline = time.monotonic() + 1.0     # allow delivery of bytes already handed to the socket
        for future in reading:
            future.result()
    ctx.note("responses", {"active": [len(one.answered) for one in active], "late": [len(one.answered) for one in late],
                           "late_due": [one.due for one in late]})
    for one in active + late:
        one.judge()


class Client:
    """A connection that asks for one key and checks what comes back."""

    def __init__(self, ctx, key: bytes, value: bytes):
        self.ctx, self.schema, self.key, self.value = ctx, ctx.schema, key, value
        self.conn = ctx.connect()
        self.sock = self.conn.sock
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, WINDOW)
        self.sent = 0                       # requests, with the RequestIds 1, 2, ...
        self.answered: list[int] = []       # RequestIds, in the order of the responses
        self.due = 0                        # requests that the server had read before SIGTERM, as far as it is known
        self.wrong: str | None = None       # the first response that is not the value
        self.rest = bytearray()             # of a response that is not complete
        self.deadline = float("inf")        # until when to wait for more

    def close(self) -> None:
        self.conn.close()

    def ask(self, count: int) -> None:
        self.sock.settimeout(5.0)
        self.sock.sendall(b"".join(self.schema.request("GET", self.sent + i, {"Key": self.key})
                                   for i in range(1, count + 1)))
        self.sent += count

    def answered_first(self) -> None:
        """Wait until the first response has begun to arrive."""
        ready, _, _ = select.select([self.sock], [], [], 5.0)
        self.ctx.check(ready, "no response within 5000 ms of the request")

    def count_read(self) -> None:
        """The server process has read the requests that neither the kernel of the client nor that of the node holds
        any more, whether it has begun to execute them or keeps them in a buffer of its own."""
        size = len(self.schema.request("GET", 1, {"Key": self.key}))
        self.due = bytes_read(self.ctx, self.sock, self.sent * size) // size

    def _read(self) -> bool:
        """Read once; False when there is nothing more to read."""
        while True:
            left = self.deadline - time.monotonic()
            if left <= 0:
                return False
            self.sock.settimeout(min(left, 0.2))
            try:
                chunk = self.sock.recv(1 << 18)
                break
            except TimeoutError:
                continue
            except OSError:         # reset by the server
                return False
        self.rest += chunk
        while True:
            frame, size = kvp.split_frame(self.schema, self.rest)
            if frame is None:
                return bool(chunk)
            del self.rest[:size]
            reply = self.schema.parse_response(frame)
            self.answered.append(reply.request_id)
            if self.wrong is None and not (reply.ok and reply["Value"] == self.value):
                self.wrong = f"response {len(self.answered)}, {reply.status}, does not carry the value of the key"

    def read_to_the_end(self) -> None:
        while self._read():
            pass

    def keep_asking(self) -> None:
        """Send a new request for every response, at the pace of a client that does something with what it gets."""
        self.ask(AHEAD)
        while self._read():
            try:
                self.ask(AHEAD - (self.sent - len(self.answered)))
            except OSError:         # closed for writing: what has been sent to this client is still to be read
                return self.read_to_the_end()
            time.sleep(0.002)

    def judge(self) -> None:
        """All responses are complete, right, and those to the first requests: a request can only be read after those
        in front of it, so that every request before an answered one has been read and has to be answered. So has
        every request that is known to have been read before SIGTERM."""
        got = sorted(self.answered)
        self.ctx.check(not self.rest, f"a connection ended with {len(self.rest)} bytes of a response that never became "
                                      f"complete, after {len(got)} complete ones (REQ-F1-OPS-002)")
        self.ctx.check(self.wrong is None, self.wrong)
        self.ctx.check(got == list(range(1, len(got) + 1)), "the requests that were answered are not the first ones "
                                                            f"that the client sent: {_gaps(got)} are missing")
        self.ctx.check(len(got) >= self.due, f"the server had read {self.due} requests of a client before SIGTERM, but "
                                             f"answered only the first {len(got)} (REQ-F1-OPS-001)")
        self.ctx.check(len(got) > 0, "a client that reads got no response at all")


def _gaps(got: list[int]) -> list[int]:
    return sorted(set(range(1, got[-1] + 1)) - set(got))[:5] if got else []
