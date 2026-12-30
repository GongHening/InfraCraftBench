# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""How long a GET and a PUT wait, once per millisecond, while something else goes on in the server.

The requests are sent by a process of their own, because the checks that use it keep their interpreter busy. What it
reports for a request is a lower bound: the time from sending it to the last moment at which its response is known not
to have been there. A pause of the grader therefore never looks like a pause of the server.

The process reads its orders as one line of JSON from standard input, prints the time of the first request once its
connections are open, goes on until standard input ends, and then prints what it has measured."""

from __future__ import annotations

import contextlib
import json
import math
import select
import socket
import struct
import subprocess
import sys
import time

HEAD = struct.Struct(">IHBBHQH")     # Length, Magic, Version, Opcode, Flags, RequestId and Status of a response
CONNECTIONS = 16
IN_FLIGHT = 128         # spec Section 5: requests in flight on one connection
INTERVAL_S = 0.001
DRAIN_S = 5.0           # for responses that are still missing at the end
LIMIT_S = 0.100         # REQ-F1-ROB-004
PER_SECOND = round(1 / INTERVAL_S)


# ---------------------------------------------------------------- in the process
def connect(address: tuple[str, int], hello: bytes) -> socket.socket:
    sock = socket.create_connection(address, timeout=10)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    sock.sendall(hello)
    answer = b""
    while len(answer) < HEAD.size or len(answer) < 4 + HEAD.unpack_from(answer)[0]:
        chunk = sock.recv(4096)
        if not chunk:
            raise ConnectionError("the server closed a connection instead of answering HELLO")
        answer += chunk
    if HEAD.unpack_from(answer)[-1] != 0:
        raise ConnectionError("HELLO was not answered OK")
    return sock


def measure(address: tuple[str, int], hello: bytes, requests: dict[str, list[bytes]], stop, started) -> dict:
    """Send the next request of every list each INTERVAL_S, on the connections in turn, until stop becomes readable.
    Returns, for every list, one entry per interval: the seconds waited, or None for a request that was not answered
    OK or that could not be sent because every connection had 128 requests in flight."""
    socks = [connect(address, hello) for _ in range(CONNECTIONS)]
    numbers = {sock: i for i, sock in enumerate(socks)}
    received = [bytearray() for _ in socks]
    load = [0] * CONNECTIONS
    waited: dict[str, list] = {name: [] for name in requests}
    in_flight: dict[int, tuple] = {}
    sent = turn = 0
    start = due = time.monotonic()
    started(start)
    empty_at = start          # when the sockets were last looked at: what is found next was not there then
    end = None
    while end is None or (in_flight and time.monotonic() < end):
        while end is None and due <= time.monotonic():
            for name, frames in requests.items():
                results = waited[name]
                results.append(None)
                lane = next((i % CONNECTIONS for i in range(turn, turn + CONNECTIONS)
                             if load[i % CONNECTIONS] < IN_FLIGHT), None)
                turn += 1
                if lane is None:
                    continue
                frame = frames[(len(results) - 1) % len(frames)]
                sent += 1
                socks[lane].sendall(frame[:10] + sent.to_bytes(8, "big") + frame[18:])
                in_flight[sent] = (results, len(results) - 1, time.monotonic())
                load[lane] += 1
            due = start + len(results) * INTERVAL_S
        looking_at = time.monotonic()
        pause = max(0.0, due - looking_at) if end is None else 0.05
        readable, _, _ = select.select([*socks, stop] if end is None else socks, [], [], pause)
        for sock in readable:
            if sock is stop:
                end = time.monotonic() + DRAIN_S
                continue
            chunk = sock.recv(1 << 20)
            if not chunk:
                raise ConnectionError("the server closed a connection")
            lane = numbers[sock]
            buf = received[lane]
            buf += chunk
            while len(buf) >= HEAD.size:
                length, _, _, _, _, rid, status = HEAD.unpack_from(buf)
                if len(buf) < 4 + length:
                    break
                del buf[:4 + length]
                if rid not in in_flight:
                    raise ConnectionError("the server sent a response with the RequestId of no request in flight")
                results, index, sent_at = in_flight.pop(rid)
                load[lane] -= 1
                if status == 0:
                    results[index] = round(max(0.0, empty_at - sent_at), 5)
        empty_at = looking_at
    for sock in socks:
        sock.close()
    return {"start": start, "waited": waited}


def main() -> None:
    orders = json.loads(sys.stdin.readline())
    requests = {name: [bytes.fromhex(frame) for frame in frames] for name, frames in orders["requests"].items()}
    result = measure(tuple(orders["address"]), bytes.fromhex(orders["hello"]), requests, sys.stdin,
                     lambda start: print(start, flush=True))
    print(json.dumps(result))


# ---------------------------------------------------------------- in the check
class Prober:
    """The process, from its first request until stop(). It needs the frames of GETs and of PUTs that always succeed."""

    def __init__(self, ctx, requests: dict[str, list[bytes]], name: str):
        self.ctx = ctx
        s = ctx.schema
        host, port = ctx.addr("kv").rsplit(":", 1)
        hello = s.request("HELLO", 1, {"MinVersion": s.version, "MaxVersion": s.version,
                                       "Capabilities": s.caps_mask(), "ClientName": b"probe"})
        orders = {"address": [host, int(port)], "hello": hello.hex(),
                  "requests": {name: [frame.hex() for frame in frames] for name, frames in requests.items()}}
        self.errors = open(ctx.out / f"{name}.stderr", "w+")
        self.process = subprocess.Popen([sys.executable, __file__], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=self.errors, text=True)
        try:
            self.process.stdin.write(json.dumps(orders) + "\n")
            self.process.stdin.flush()
            if not self.process.stdout.readline():
                self._failed()
        except BaseException:
            self.close()
            raise

    def __enter__(self) -> "Prober":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def stop(self) -> dict:
        self.process.stdin.close()
        report = self.process.stdout.read()
        if self.process.wait() != 0:
            self._failed()
        return json.loads(report)

    def _failed(self) -> None:
        self.process.wait()
        self.errors.seek(0)
        lines = self.errors.read().strip().splitlines()
        self.ctx.fail(f"the connections that measure latency failed: {lines[-1] if lines else 'no message'}")

    def close(self) -> None:
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait()
        for stream in (self.process.stdin, self.process.stdout, self.errors):
            with contextlib.suppress(OSError):
                stream.close()


def slow_seconds(report: dict, name: str, periods: list[tuple[float, float]]) -> list[tuple[float, int]]:
    """The seconds within the periods in which more than 1 % of the requests waited longer than 100 ms: when they
    begin and how many requests waited.

    A second begins with a request that waited, so that one pause of the server is counted once, wherever it falls."""
    late = [waited is None or waited > LIMIT_S for waited in report["waited"][name]]
    found = []
    for begin, end in periods:
        at = max(0, math.ceil((begin - report["start"]) / INTERVAL_S))
        last = min(len(late), math.ceil((end - report["start"]) / INTERVAL_S))
        while at < last:
            count = sum(late[at:min(at + PER_SECOND, last)]) if late[at] else 0
            if count > PER_SECOND // 100:
                found.append((report["start"] + at * INTERVAL_S, count))
                at += PER_SECOND
            else:
                at += 1
    return found


if __name__ == "__main__":
    main()
