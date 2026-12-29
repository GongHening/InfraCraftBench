#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Development WAN proxy: TCP forwarding with latency, bandwidth limit and partition switches.

A development aid that imitates the evaluator WAN proxy closely enough to exercise replication, detection and
fencing locally. It is not the graded proxy and its numbers are not evidence.

    python3 codebase/tools/dev_wan.py --control 127.0.0.1:7500 \\
        --route east-to-west=127.0.0.1:18083->172.18.0.5:30083 \\
        --route west-to-east=127.0.0.1:28083->172.19.0.5:30083

Control API (JSON over HTTP on --control):
    POST /routes/{name|*}   {"partitioned": true, "latency_ms": 20, "bandwidth_bytes_per_s": 4000000}
    GET  /routes            current settings of every route

A partitioned route stops forwarding in both directions without closing connections (packets are "dropped");
new connections are accepted and then stall, as with a cut link.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
import time


class Route:
    def __init__(self, name: str, listen: tuple[str, int], target: tuple[str, int]):
        self.name, self.listen, self.target = name, listen, target
        self.partitioned = False
        self.latency_ms = 0
        self.bandwidth = 0          # bytes per second per direction; 0 = unlimited
        self.healed = asyncio.Event()
        self.healed.set()

    def settings(self) -> dict:
        return {"name": self.name, "partitioned": self.partitioned, "latency_ms": self.latency_ms,
                "bandwidth_bytes_per_s": self.bandwidth}

    def apply(self, change: dict) -> None:
        if "partitioned" in change:
            self.partitioned = bool(change["partitioned"])
            if self.partitioned:
                self.healed.clear()
            else:
                self.healed.set()
        if "latency_ms" in change:
            self.latency_ms = max(0, int(change["latency_ms"]))
        if "bandwidth_bytes_per_s" in change:
            self.bandwidth = max(0, int(change["bandwidth_bytes_per_s"]))


class Bucket:
    """Token bucket of one direction of one connection's route."""

    def __init__(self, route: Route):
        self.route = route
        self.available = 0.0
        self.stamp = time.monotonic()

    async def take(self, count: int) -> None:
        while self.route.bandwidth:
            now = time.monotonic()
            self.available = min(float(self.route.bandwidth), self.available + (now - self.stamp) * self.route.bandwidth)
            self.stamp = now
            if self.available >= count:
                self.available -= count
                return
            await asyncio.sleep((count - self.available) / self.route.bandwidth)


async def pump(route: Route, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    bucket = Bucket(route)
    try:
        while True:
            data = await reader.read(16384)
            if not data:
                break
            await route.healed.wait()
            if route.latency_ms:
                await asyncio.sleep(route.latency_ms / 2000.0)
            await bucket.take(len(data))
            writer.write(data)
            await writer.drain()
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def serve(route: Route) -> asyncio.base_events.Server:
    async def accept(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await route.healed.wait()
        try:
            upstream_reader, upstream_writer = await asyncio.open_connection(*route.target)
        except OSError:
            writer.close()
            return
        await asyncio.gather(pump(route, reader, upstream_writer), pump(route, upstream_reader, writer))

    return await asyncio.start_server(accept, *route.listen)


async def control(routes: dict, host: str, port: int) -> asyncio.base_events.Server:
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        status, value = 400, {"error": "bad request"}
        try:
            request_line = (await reader.readline()).decode("latin-1").split()
            headers = {}
            while True:
                line = (await reader.readline()).decode("latin-1").strip()
                if not line:
                    break
                name, _, rest = line.partition(":")
                headers[name.lower()] = rest.strip()
            body = await reader.readexactly(int(headers.get("content-length", "0") or 0))
            method, path = request_line[0], request_line[1]
            match = re.fullmatch(r"/routes(?:/([A-Za-z0-9*_-]+))?", path)
            if match and method == "GET":
                status, value = 200, {"routes": [r.settings() for r in routes.values()]}
            elif match and method == "POST" and match.group(1):
                change = json.loads(body or b"{}")
                selected = routes.values() if match.group(1) == "*" else [routes[match.group(1)]]
                for route in selected:
                    route.apply(change)
                status, value = 200, {"routes": [r.settings() for r in selected]}
            else:
                status, value = 404, {"error": "unknown path"}
        except (KeyError, ValueError, IndexError, asyncio.IncompleteReadError) as exc:
            status, value = 400, {"error": str(exc)}
        data = json.dumps(value).encode()
        writer.write(b"HTTP/1.1 %d X\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n"
                     % (status, len(data)) + data)
        await writer.drain()
        writer.close()

    return await asyncio.start_server(handle, host, port)


def parse_route(text: str) -> Route:
    match = re.fullmatch(r"([A-Za-z0-9_-]+)=([^:]+):(\d+)->([^:]+):(\d+)", text)
    if match is None:
        raise argparse.ArgumentTypeError("route must be NAME=HOST:PORT->HOST:PORT")
    return Route(match.group(1), (match.group(2), int(match.group(3))), (match.group(4), int(match.group(5))))


async def main_async(args) -> None:
    routes = {}
    for text in args.route:
        route = parse_route(text)
        routes[route.name] = route
    servers = [await serve(route) for route in routes.values()]
    host, port = args.control.rsplit(":", 1)
    servers.append(await control(routes, host, int(port)))
    print("dev WAN proxy: %d routes, control on %s" % (len(routes), args.control), file=sys.stderr)
    await asyncio.gather(*(server.serve_forever() for server in servers))


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Development WAN proxy")
    parser.add_argument("--route", action="append", required=True)
    parser.add_argument("--control", default="127.0.0.1:7500")
    args = parser.parse_args(argv)
    try:
        asyncio.run(main_async(args))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
