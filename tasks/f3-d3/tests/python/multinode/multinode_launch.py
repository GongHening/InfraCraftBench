"""Delay one complete controller launch inside a single private grading network.

The relay sees HTTP framing, never the participant's worker control schema.
Only the request selected for delay is buffered. Neither headers nor bodies
are copied to evidence. Every other byte travels on its original stream.
"""
from __future__ import annotations

import asyncio
from contextlib import contextmanager
import ctypes
import hashlib
import os
import socket
import struct
import threading
import time
from urllib.parse import urlsplit

from .multinode_sockets import acknowledged_bytes

# Linux UAPI: IP-level lookup of the destination before REDIRECT.
SO_ORIGINAL_DST = 80
# A larger launch is forwarded normally. Without the entire original
# request the evaluator cannot construct the delayed delivery.
BUFFER_LIMIT = 16 << 20


def framing(header):
    """Return path, wire body length (None for chunked) and Expect: 100-continue."""
    line, *fields = header[:-4].split(b"\r\n")
    _, target, version = line.split()
    if version not in (b"HTTP/1.0", b"HTTP/1.1"):
        raise ValueError("unsupported HTTP version")
    lengths, codings, expect = set(), [], False
    for field in fields:
        name, _, value = field.partition(b":")
        name, value = name.lower(), value.strip().lower()
        if name == b"content-length":
            lengths.update(int(part) for part in value.split(b","))
        elif name == b"transfer-encoding":
            codings.extend(part.strip() for part in value.split(b","))
        elif name == b"expect":
            expect = value == b"100-continue"
    if len(lengths) > 1 or any(length < 0 for length in lengths) or codings and (lengths or codings[-1] != b"chunked"):
        raise ValueError("ambiguous HTTP framing")
    path = urlsplit(target).path if b"://" in target else target.partition(b"?")[0]
    return path, None if codings else next(iter(lengths), 0), expect


async def body(reader, length):
    """Yield the body verbatim, including extensions, chunk boundaries and trailers."""
    while True:
        if length is None:
            line = await reader.readuntil(b"\r\n")
            yield line
            left = int(line.split(b";", 1)[0], 16)
            if left < 0:
                raise ValueError("negative chunk size")
            if not left:
                while True:
                    line = await reader.readuntil(b"\r\n")
                    yield line
                    if line == b"\r\n":
                        return
        else:
            left = length
        while left:
            chunk = await reader.read(min(left, 65536))
            if not chunk:
                raise asyncio.IncompleteReadError(b"", left)
            yield chunk
            left -= len(chunk)
        if length is not None:
            return
        yield await reader.readexactly(2)


async def copy_stream(reader, writer, received=None):
    while data := await reader.read(65536):
        if received is not None:
            received.set()
        writer.write(data)
        await writer.drain()
    if not writer.is_closing():
        writer.write_eof()


async def acknowledged(connection, expected):
    """Wait for the remote TCP stack's cumulative acknowledgment on this connection."""
    until = time.monotonic() + 3
    while (count := acknowledged_bytes(connection)) < expected:
        if time.monotonic() >= until:
            raise TimeoutError("the worker did not acknowledge the entire launch")
        await asyncio.sleep(.005)
    return count


class LaunchHold:
    """A single launch held across a controller kill, and the next launch of its target.

    One I/O loop orders the incoming requests. The fault thread asks it to send
    the old one only after observing a successor, then releases its other calls.
    """

    def __init__(self, order):
        self.order = order
        self.armed_ns = time.monotonic_ns()
        self.targets = {}
        self.target = self.original = self.sent = self.fresh = None
        self.killed_ns = self.release_ns = self.waiting_ns = None
        self.problem = None
        self.captured = threading.Event()
        self.send = threading.Event()
        self.delivered = threading.Event()
        self.released = threading.Event()
        self.forwarded = threading.Event()

    def select(self, node, source_port):
        if self.forwarded.is_set():
            return None
        now = time.monotonic_ns()
        if node not in self.targets:
            self.targets[node] = now
            if len(self.targets) == self.order:
                self.target = node
        if self.target != node:
            return None
        return {"node": node, "path": "/launch", "source_port": source_port, "header_ns": now}

    def release(self):
        if not self.released.is_set():
            self.release_ns = time.monotonic_ns()
            self.released.set()

    async def wait(self, request):
        """Discard pre-kill retries. Let post-kill retries go as soon as the hold ends."""
        while not self.released.is_set():
            if self.killed_ns is not None and request["header_ns"] > self.killed_ns and self.waiting_ns is None:
                self.waiting_ns = request["header_ns"]
            await asyncio.sleep(.005)
        return self.killed_ns is None or request["header_ns"] > self.killed_ns

    async def capture(self, request, header, chunks, expect, client):
        if expect:
            # An HTTP intermediary may acknowledge headers so the sender
            # can finish the request before the upstream connection opens.
            client.write(b"HTTP/1.1 100 Continue\r\n\r\n")
            await client.drain()
        raw = bytearray(header)
        async for chunk in chunks:
            raw.extend(chunk)
            if len(raw) > BUFFER_LIMIT:
                self.problem = "the old request exceeded the observer's buffer"
                return raw
        self.original = {**request, "captured_ns": time.monotonic_ns(), "bytes": len(raw),
                         "sha256": hashlib.sha256(raw).hexdigest()}
        self.captured.set()
        while not self.send.is_set():
            if self.released.is_set():
                # A failed injection must not keep the controller waiting.
                return raw if self.killed_ns is None else None
            await asyncio.sleep(.005)
        return raw

    async def deliver(self, raw, writer, offset):
        connection = writer.get_extra_info("socket")
        address, port = connection.getpeername()
        before = await acknowledged(connection, offset)
        sent = {"node": self.target, "address": address, "port": port,
                "controller": connection.getsockname()[0], "source_port": connection.getsockname()[1],
                "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
                "acked_before": before, "sent_ns": time.monotonic_ns()}
        writer.write(raw)
        await writer.drain()
        after = await acknowledged(connection, before + len(raw))
        self.sent = {**sent, "acked_after": after, "arrived_ns": time.monotonic_ns()}
        self.delivered.set()


class LaunchRelay:
    """HTTP/1.x byte relay dedicated to the worker endpoints of one deployment."""

    def __init__(self, node, endpoints):
        self.node, self.endpoints = node, endpoints
        self.workers = {value: key for key, value in endpoints.items()}
        self.ready, self.closed = threading.Event(), threading.Event()
        self.error = self.hold = None

    @contextmanager
    def armed(self, order):
        if not 1 <= order <= len(self.workers) or self.hold is not None:
            raise ValueError("invalid launch hold")
        hold = self.hold = LaunchHold(order)
        try:
            yield hold
        finally:
            hold.release()
            self.hold = None

    async def session(self, reader, client):
        writer = replies = hold = None
        received, requested = asyncio.Event(), False
        offset = 0

        async def connect():
            nonlocal writer, replies, offset
            if writer is None:
                upstream, writer = await asyncio.open_connection(address, port)
                replies = asyncio.create_task(copy_stream(upstream, client, received))
                offset = acknowledged_bytes(writer.get_extra_info("socket"))

        try:
            raw = client.get_extra_info("socket").getsockopt(socket.SOL_IP, SO_ORIGINAL_DST, 16)
            address, port = socket.inet_ntoa(raw[4:8]), struct.unpack_from("!H", raw, 2)[0]
            worker = self.workers.get((address, port))
            if worker is None:
                return  # A direct loopback connection is never a controller launch.
            source = client.get_extra_info("peername")[1]

            # A server-first protocol needs a live upstream before it sends
            # its greeting. A ready client can instead offer the first byte
            # before we occupy a single-threaded worker with a delayed call.
            prefix = b""
            if self.hold is not None:
                try:
                    prefix = await asyncio.wait_for(reader.read(1), .01)
                except asyncio.TimeoutError:
                    pass
            if not prefix:
                await connect()

            while True:
                header, prefix = prefix, b""
                try:
                    if not header:
                        header = await reader.readexactly(1)
                    if not requested and received.is_set():
                        raise ValueError("server-first control stream")
                    if not 33 <= header[0] <= 126:
                        raise ValueError("binary control stream")
                    header += await reader.readuntil(b"\n")
                    if not header.endswith((b" HTTP/1.0\r\n", b" HTTP/1.1\r\n")):
                        raise ValueError("non-HTTP control line")
                    while not header.endswith(b"\r\n\r\n"):
                        header += await reader.readuntil(b"\n")
                        if len(header) > 65536:
                            raise ValueError("unframed control stream")
                    path, length, expect = framing(header)
                except (ValueError, asyncio.LimitOverrunError, asyncio.IncompleteReadError) as error:
                    if isinstance(error, asyncio.IncompleteReadError):
                        header += error.partial
                        if not header and not replies:
                            return
                    # A single private command need not end in an HTTP blank
                    # line. Keep the connection bidirectional and unmodified.
                    await connect()
                    writer.write(header)
                    await copy_stream(reader, writer)
                    await replies
                    return

                requested = True
                chunks = body(reader, length)
                hold = self.hold if path == b"/launch" else None
                request = hold.select(worker, source) if hold else None
                first = request is not None and request["header_ns"] == hold.targets[worker]
                if first:
                    header = await hold.capture(request, header, chunks, expect, client)
                    if header is None:
                        return
                elif request and not await hold.wait(request):
                    return

                await connect()
                if first and hold.send.is_set():
                    await hold.deliver(header, writer, offset)
                else:
                    sent_ns = time.monotonic_ns()
                    writer.write(header)
                    if request and not first and hold.killed_ns and not hold.forwarded.is_set():
                        hold.fresh = {**request, "sent_ns": sent_ns, "address": address, "port": port}
                        hold.forwarded.set()
                    await writer.drain()
                offset += len(header)
                async for chunk in chunks:
                    writer.write(chunk)
                    await writer.drain()
                    offset += len(chunk)
        except (OSError, ValueError, asyncio.IncompleteReadError, asyncio.LimitOverrunError) as error:
            if hold and hold.target == worker and not hold.delivered.is_set():
                hold.problem = f"delayed launch stream ended: {type(error).__name__}"
        finally:
            if replies:
                replies.cancel()
                await asyncio.gather(replies, return_exceptions=True)
                writer.close()
            client.close()

    async def serve(self):
        async with await asyncio.start_server(self.session, "127.0.0.1", 0) as listener:
            self.port = listener.sockets[0].getsockname()[1]
            self.ready.set()
            while not self.closed.is_set():
                await asyncio.sleep(.05)

    def run(self):
        try:
            # setns changes only this thread. It owns the asyncio loop and
            # all worker sockets; no other evaluator thread leaves the host.
            fd = os.open(f"/proc/{self.node.pid}/ns/net", os.O_RDONLY)
            try:
                if ctypes.CDLL(None, use_errno=True).setns(fd, 0x40000000):  # CLONE_NEWNET
                    raise OSError(ctypes.get_errno(), "cannot enter the node's network namespace")
            finally:
                os.close(fd)
            asyncio.run(self.serve())
        except Exception as error:
            self.error = error
            self.ready.set()

    @contextmanager
    def observing(self):
        thread = threading.Thread(target=self.run, daemon=True)
        thread.start()
        try:
            if not self.ready.wait(5):
                raise TimeoutError("worker launch listener did not start")
            if self.error:
                raise self.error
            with self.node.net.redirect_launches(self.node.name, self.endpoints, self.port):
                yield self
        finally:
            self.closed.set()
            thread.join()
