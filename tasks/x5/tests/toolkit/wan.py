#!/usr/bin/env python3
"""A cuttable WAN with per-direction bandwidth shared by all forwarded sockets."""
from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import time

CHUNK = 64 * 1024


class Link:
    def __init__(self, spec):
        self.rate = spec.get("bytes_per_second", 50_000_000)
        self.rtt_ms = spec.get("rtt_ms", 40)
        self.healed = asyncio.Event()
        if not spec.get("cut", False):
            self.healed.set()
        self.token = 0.
        self.stamp = time.monotonic()
        self.lock = asyncio.Lock()

    def update(self, args):
        if "bytes_per_second" in args:
            value = args["bytes_per_second"]
            if type(value) is not int or value < 0:
                raise ValueError("invalid bandwidth")
            self.rate = value
        if "rtt_ms" in args:
            value = args["rtt_ms"]
            if type(value) is not int or value < 0:
                raise ValueError("invalid RTT")
            self.rtt_ms = value
        if "cut" in args:
            if type(args["cut"]) is not bool:
                raise ValueError("invalid cut switch")
            if args["cut"]:
                self.healed.clear()
            else:
                self.healed.set()
        return self.state()

    def state(self):
        return {"bytes_per_second": self.rate, "rtt_ms": self.rtt_ms, "cut": not self.healed.is_set()}

    async def take(self, amount):
        async with self.lock:
            while self.rate:
                now = time.monotonic()
                self.token = min(max(amount, self.rate / 20), self.token + (now - self.stamp) * self.rate)
                self.stamp = now
                if self.token >= amount:
                    self.token -= amount
                    break
                await asyncio.sleep(min(0.1, (amount - self.token) / self.rate))


def split_address(address):
    host, sep, port = address.rpartition(":")
    if not sep or not host or not port.isdecimal() or not 1 <= int(port) <= 65535:
        raise ValueError("invalid TCP endpoint")
    return host, int(port)


async def close(writer):
    writer.close()
    try:
        await writer.wait_closed()
    except OSError:
        pass


class Proxy:
    def __init__(self, config, log):
        self.links = {name: Link(spec) for name, spec in config["links"].items()}
        self.routes = config["routes"]
        self.control = split_address(config["control"])
        if self.control[0] != "127.0.0.1":
            raise ValueError("WAN control must be on the evaluator loopback")
        self.log = log
        self.connections = set()

    def append(self, value):
        self.log.write(json.dumps(value, separators=(",", ":"), allow_nan=False) + "\n")
        self.log.flush()

    async def pump(self, origin, destination, link):
        pipeline = asyncio.Queue(32)

        async def receive():
            while data := await origin.read(CHUNK):
                await link.healed.wait()
                await link.take(len(data))
                await pipeline.put((time.monotonic() + link.rtt_ms / 2000, data))
            await pipeline.put(None)

        async def send():
            while value := await pipeline.get():
                due, data = value
                delay = due - time.monotonic()
                if delay > 0:
                    await asyncio.sleep(delay)
                await link.healed.wait()
                destination.write(data)
                await destination.drain()

        stages = [asyncio.create_task(receive()), asyncio.create_task(send())]
        try:
            await asyncio.gather(*stages)
        finally:
            for stage in stages:
                stage.cancel()
            await asyncio.gather(*stages, return_exceptions=True)
            if destination.can_write_eof() and not destination.is_closing():
                try:
                    destination.write_eof()
                except OSError:
                    pass

    async def route(self, name, spec, reader, writer):
        request = self.links[spec["request"]]
        response = self.links[spec["response"]]
        upstream = None
        started = time.monotonic_ns()
        try:
            await asyncio.wait_for(request.healed.wait(), timeout=300)
            upstream_read, upstream = await asyncio.open_connection(*split_address(spec["target"]))
            directions = [asyncio.create_task(self.pump(reader, upstream, request)),
                          asyncio.create_task(self.pump(upstream_read, writer, response))]
            try:
                await asyncio.gather(*directions)
            finally:
                for direction in directions:
                    direction.cancel()
                await asyncio.gather(*directions, return_exceptions=True)
        except (OSError, TimeoutError):
            pass
        finally:
            self.append({"route": name, "opened_ns": started, "closed_ns": time.monotonic_ns(),
                         "connected": upstream is not None})
            if upstream is not None:
                await close(upstream)
            await close(writer)

    async def command(self, reader, writer):
        try:
            data = await asyncio.wait_for(reader.readline(), timeout=3)
            if not data or len(data) > 1024 or not data.endswith(b"\n"):
                raise ValueError("invalid WAN control frame")
            operation = json.loads(data)
            if "update" in operation:
                target = operation["link"]
                report = self.links[target].update(operation["update"])
                result = {"link": target, "at_ns": time.monotonic_ns(), **report}
                self.append(result)
            else:
                result = {"links": {name: link.state() for name, link in self.links.items()}}
        except (OSError, TypeError, KeyError, ValueError, TimeoutError) as error:
            result = {"error": str(error)}
        writer.write(json.dumps(result, separators=(",", ":")).encode() + b"\n")
        await writer.drain()
        await close(writer)

    async def run(self):
        listeners = [await asyncio.start_server(self.command, *self.control)]
        for name, spec in self.routes.items():
            for direction in ("request", "response"):
                if spec[direction] not in self.links:
                    raise ValueError("unknown directional WAN link")
            def accept(reader, writer, name=name, spec=spec):
                connection = asyncio.create_task(self.route(name, spec, reader, writer))
                self.connections.add(connection)
                connection.add_done_callback(self.connections.discard)
            listeners.append(await asyncio.start_server(accept, *split_address(spec["listen"])))
        self.append({"event": "listening", "at_ns": time.monotonic_ns(), "routes": sorted(self.routes)})
        try:
            await asyncio.gather(*(listener.serve_forever() for listener in listeners))
        finally:
            for listener in listeners:
                listener.close()
            await asyncio.gather(*(listener.wait_closed() for listener in listeners))
            connections = tuple(self.connections)
            for connection in connections:
                connection.cancel()
            await asyncio.gather(*connections, return_exceptions=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True)
    args = parser.parse_args()
    with args.log.open("x", encoding="utf-8") as log:
        asyncio.run(Proxy(json.loads(args.config.read_text()), log).run())


if __name__ == "__main__":
    main()
