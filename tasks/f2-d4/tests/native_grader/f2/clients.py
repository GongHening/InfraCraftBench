"""Clients that a check steers: crowds of requests that are watched through the accounting of the devices, clients over a plain
connection, and what the devices may still do for a client that has left."""
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import dataclass
import json
import math
import socket
import threading
import time
from typing import Callable

from native_grader.context import Inconclusive, InfraError

SECOND = 1_000_000_000
TRANSIT = 100_000_000     # ns after which a request that was sent counts as arrived
LONG = {"timeout": 600, "wait_ms": 600_000}     # the bound of WL-F2-PREEMPT and WL-F2-LONGCTX


def wait_until(ns):
    """Sleep until a time of the clock of the device logs."""
    time.sleep(max(0, (ns - time.monotonic_ns()) / 1e9))


def head(ctx, address, tag, length):
    """The request line and the header lines of a chat completion request, without the empty line that ends them."""
    lines = {"Host": address, ctx.params["headers"]["request_id"]: tag, "Content-Type": "application/json",
             "Content-Length": length, **dict(ctx.headers())}
    return ("POST /v1/chat/completions HTTP/1.1\r\n" + "".join(f"{name}: {value}\r\n" for name, value in lines.items())).encode()


class Client:
    """A chat completion request over a plain connection: the check decides whether the response is read and when the client leaves."""

    def __init__(self, ctx, body, *, address=None, receive_buffer=None):
        address = address or ctx.addr()
        host, port = address.rsplit(":", 1)
        payload = json.dumps(body).encode()
        self.tag, self.ended_ns = ctx.new_tag(), 0
        self.connection = socket.socket()
        if receive_buffer:
            self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, receive_buffer)
        self.connection.settimeout(10)
        try:
            self.connection.connect((host, int(port)))
            self.connection.sendall(head(ctx, address, self.tag, len(payload)) + b"\r\n" + payload)
        except OSError:
            self.connection.close()
            raise
        self.sent_ns = time.monotonic_ns()

    def answer(self):
        """The first bytes of the response: None while it has not begun, b"" if the server closed the connection instead."""
        self.connection.setblocking(False)
        try:
            return self.connection.recv(64, socket.MSG_PEEK)
        except BlockingIOError:
            return None
        except ConnectionError:
            return b""     # closed with a reset

    def leave(self):
        """Close the connection, whatever has arrived."""
        if not self.ended_ns:
            self.connection.close()
            self.ended_ns = time.monotonic_ns()


def accounting(ctx, tags):
    """The accounting of the tags on every device, read at the same time: a list of rows for each device."""
    tags = list(tags)
    with ThreadPoolExecutor(max_workers=len(ctx.devices)) as readers:
        return list(readers.map(lambda device: device.tag_stats(tags), ctx.devices))


@dataclass
class Member:
    """A request of a Crowd and what the accounting of the devices has shown of it."""
    tag: str
    sent_ns: int
    length: int                # of its generation
    close: Callable[[], int]   # closes the connection and returns when, or 0 if the response had ended
    node: str = ""             # the node on whose device it has a sequence
    preempted: bool = False    # it lost its sequence before its last token and has got no token since
    tokens: int = 0
    changed_ns: int = 0        # when `node` or `tokens` was last seen to change
    ended_ns: int = 0          # when its client left, or 0

    def leave(self):
        self.ended_ns = self.ended_ns or self.close()

    def waits(self):
        """It waits for the recomputation of its KV."""
        return self.preempted and not self.node


class Crowd:
    """Requests that are sent together and watched through the accounting of the devices while they are in flight."""

    def __init__(self, ctx, pool, bodies, **options):
        self.ctx, self.members = ctx, {}
        bodies = list(bodies)
        lengths = [ctx.oracle.expected(body)[0]["completion_tokens"] for body in bodies]
        ready = threading.Barrier(len(bodies) + 1)

        def send(body, length):
            def register(response, close):
                if member := self.members.get(response.tag):     # sent once more, to another address
                    member.sent_ns, member.close = response.arrived_ns, close
                    return
                self.members[response.tag] = Member(response.tag, response.arrived_ns, length, close)
                ready.wait(timeout=10)
            return ctx.chat(body, verify=False, on_sent=register, **options)

        self.jobs = [pool.submit(send, *request) for request in zip(bodies, lengths)]
        try:
            ready.wait(timeout=10)
        except threading.BrokenBarrierError as exc:
            for job in wait(self.jobs, timeout=1).done:
                if not job.exception():
                    ctx.verify(job.result())     # its connection failed
            raise InfraError("the clients could not send their requests") from exc

    def busy(self):
        return not all(job.done() for job in self.jobs)

    def look(self):
        """Read the accounting of every request once and return the requests."""
        members = list(self.members.values())
        shares = accounting(self.ctx, [member.tag for member in members])
        now = time.monotonic_ns()
        for member, *rows in zip(members, *shares):
            node = next((device.node for device, row in zip(self.ctx.devices, rows) if int(row["seqs_open"])), "")
            tokens = sum(int(row["tokens_produced"]) for row in rows)
            if tokens > member.tokens:
                member.preempted = False
            if member.node and not node and tokens < member.length:
                member.preempted = True
            if (node, tokens) != (member.node, member.tokens):
                member.node, member.tokens, member.changed_ns = node, tokens, now
        return members

    def until(self, reached):
        """Look until the requests have reached the state that the test needs, and return what `reached` gives for them."""
        while self.busy():
            if state := reached(self.look()):
                return state
            time.sleep(.001)
        # All responses have ended: one of them is wrong, or the test says nothing.
        self.ctx.verify_many([response for response in self.responses() if not response.cancelled])
        raise Inconclusive("the requests did not reach the state that the test needs")

    def find(self, wanted):
        """Look until a request is in the wanted state, and return it."""
        return self.until(lambda members: next(filter(wanted, members), None))

    def responses(self):
        """The responses in the order of the requests, when all of them have ended."""
        return [job.result() for job in self.jobs]


def suspended(ctx, tag, at):
    """Whether the request waited for its recomputation then: it had had a sequence on a device and had none."""
    sequences = [sequence for device in ctx.devices for sequence in device.seqs(tag)]
    return (any(seq["closed"] and seq["closed"] <= at for seq in sequences)
            and not any(seq["opened"] <= at < (seq["closed"] or math.inf) for seq in sequences))


def gone(ctx, clients, resumed=None):
    """From 1000 ms after its client has left, a request has no sequence on a device, gets no token and is in no new Step.

    With `resumed`, a node and the time at which its paused processes run again, these 1000 ms begin there not before that time.
    Returns the tokens by tag."""
    clients = list(clients)
    if not clients or not all(client.ended_ns for client in clients):
        raise Inconclusive("no confirmed close for a cancellation check")
    tags, limits = [client.tag for client in clients], {}
    for device in ctx.devices:
        after = resumed[1] if resumed and resumed[0] == device.node else 0
        limits[device.node] = {client.tag: max(client.ended_ns, after) + SECOND for client in clients}
    wait_until(max(limit for by_tag in limits.values() for limit in by_tag.values()))
    held = {row["tag"] for rows in accounting(ctx, tags) for row in rows if int(row["seqs_open"])}
    ctx.check(not held, f"{len(held)} of {len(tags)} requests held a sequence 1000 ms after their client had left")
    for device in ctx.devices:
        limit = limits[device.node]
        late = {tag for tag, tokens in device.token_events(tags).items() if any(token["produced_ns"] > limit[tag] for token in tokens)}
        late |= {tag for tag, _, step, _ in device.completed_entries(tags) if step[2] > limit[tag]}
        ctx.check(not late, f"{device.node} worked for {len(late)} of {len(tags)} requests later than 1000 ms after their client had left")
    return ctx.produced(tags)
