"""Private per-role TCP relay for bounded, source-specific link faults."""
import asyncio
import base64
import json
import struct
from pathlib import Path
import time
from urllib.parse import parse_qs, urlsplit


CONFIG = json.loads(Path("/relay-config.json").read_text())
ROLE = CONFIG["role"]
TARGET = CONFIG["target"]
USERS = CONFIG["actual_addresses"]
PUBLIC_PORTS = {7000, 7001, 8000, 8050, *range(11000, 11065)}
RULES = {}
ACTIVE = {}
FLAP_RECOVERY = {}
EVENTS = []
TRACE = False
TRACE_EVENTS = []


def event(kind, **fields):
    if len(EVENTS) >= 30000:
        del EVENTS[:5000]
    row = {"kind": kind, "at_ns": time.monotonic_ns(), **fields}
    EVENTS.append(row)
    return row


def rule_for(source):
    entry = RULES.get(source)
    if entry and time.monotonic_ns() < entry["until_ns"]:
        return entry["mode"], entry["delay_ms"]
    return "healthy", 0


def faulted(mode, number):
    return mode == "drop" or (mode == "flap" and int(time.monotonic() * 5) % 2 == 0) or (
        mode == "loss-delay" and number % 5 == 0
    )


def trace(chunk, buf, source, port, direction, stream):
    if not TRACE or source != "client" or len(TRACE_EVENTS) >= 600:
        return
    if port == 8000:
        if chunk.startswith((b"GET ", b"HTTP/")):
            first = chunk.split(b"\r\n", 1)[0].decode("latin1")
            TRACE_EVENTS.append({"role": ROLE, "port": port, "direction": direction,
                                 "stream": stream, "line": first, "at_ns": time.monotonic_ns()})
        return
    if port not in (7000, 7001):
        return
    buf.extend(chunk)
    while len(buf) >= 4:
        size = struct.unpack_from(">I", buf)[0]
        if size > 2097152 or size < 14:
            buf.clear()
            return
        if len(buf) < size + 4:
            return
        if size <= 512:
            TRACE_EVENTS.append({"role": ROLE, "port": port, "direction": direction,
                                 "stream": stream, "at_ns": time.monotonic_ns(),
                                 "frame": base64.b64encode(buf[:size + 4]).decode()})
        del buf[:size + 4]


async def duplex(incoming, outgoing, source, port, direction, stream):
    number = 0
    flow = source, port, direction
    buf = bytearray()
    while data := await incoming.read(65536):
        number += 1
        trace(data, buf, source, port, direction, stream)
        mode, delay = rule_for(source)
        if faulted(mode, number):
            dropped = event("drop", source=source, role=ROLE, port=port, direction=direction, bytes=len(data))
            if mode == "flap":
                FLAP_RECOVERY[flow] = dropped["at_ns"]
            return
        if delay:
            began = time.monotonic_ns()
            await asyncio.sleep(delay / 1000)
            event("delay", source=source, role=ROLE, port=port, direction=direction, bytes=len(data),
                  elapsed_ns=time.monotonic_ns() - began)
        outgoing.write(data)
        await outgoing.drain()
        if mode in ("healthy", "flap") and (last_drop := FLAP_RECOVERY.pop(flow, None)) is not None:
            event("resume", source=source, role=ROLE, port=port, direction=direction,
                  bytes=len(data), drop_at_ns=last_drop)


async def proxy(incoming, client):
    ip, client_port = client.get_extra_info("peername")[:2]
    stream = f"{ip}:{client_port}"
    source = USERS.get(ip, "client")
    port = client.get_extra_info("sockname")[1]
    if rule_for(source)[0] == "drop":
        event("reject", source=source, role=ROLE, port=port)
        client.close()
        return
    server = None
    try:
        upstream, server = await asyncio.wait_for(asyncio.open_connection(TARGET, port), timeout=.5)
        ACTIVE[client] = (source, server)
        jobs = [asyncio.create_task(duplex(incoming, server, source, port, "inbound", stream)),
                asyncio.create_task(duplex(upstream, client, source, port, "outbound", stream))]
        _, pending = await asyncio.wait(jobs, return_when=asyncio.FIRST_COMPLETED)
        for job in pending:
            job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)
    except (OSError, asyncio.TimeoutError):
        pass
    finally:
        ACTIVE.pop(client, None)
        client.close()
        if server:
            server.close()


async def http_read(reader):
    raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=5)
    request, *headers = raw.decode("latin1").split("\r\n")
    method, path, _ = request.split()
    fields = {key.lower(): value for key, value in (header.split(": ", 1) for header in headers if ": " in header)}
    length = int(fields.get("content-length", "0"))
    if not 0 <= length <= 1 << 20:
        raise ValueError("control request exceeded bound")
    body = await reader.readexactly(length) if length else b""
    return method, path, fields, body


async def response(writer, code, body):
    raw = json.dumps(body).encode()
    writer.write(f"HTTP/1.1 {code} response\r\nContent-Type: application/json\r\n"
                 f"Content-Length: {len(raw)}\r\nConnection: close\r\n\r\n".encode() + raw)
    await writer.drain()


async def node_agent(reader, writer):
    server = None
    try:
        method, path, headers, body = await http_read(reader)
        if method == "POST" and urlsplit(path).path == "/v1/services":
            launch = json.loads(body)
            # Convert the public inventory address to the node's private bind
            # address through the service's existing command-line interface.
            if launch.get("name") == "storage":
                if "--bind" not in launch["command"]:
                    launch["command"] += ["--bind", TARGET]
                launch.setdefault("env", {})["F1D5_WALL_SOURCE"] = "/clock/offset"
            body = json.dumps(launch).encode()
        headers["content-length"] = str(len(body))
        headers["connection"] = "close"
        upstream, server = await asyncio.open_connection(TARGET, 7070)
        lines = [f"{method} {path} HTTP/1.1", *[f"{key}: {value}" for key, value in headers.items()], "", ""]
        server.write("\r\n".join(lines).encode() + body)
        await server.drain()
        while data := await upstream.read(65536):
            writer.write(data)
            await writer.drain()
    except (ValueError, KeyError, OSError, asyncio.IncompleteReadError, asyncio.TimeoutError):
        pass
    finally:
        writer.close()
        if server:
            server.close()


async def control(reader, writer):
    global TRACE
    try:
        method, path, headers, body = await http_read(reader)
        if headers.get("authorization") != "Bearer " + CONFIG["token"]:
            await response(writer, 403, {})
            return
        if method == "POST" and path == "/rule":
            request = json.loads(body)
            source = request["source"]
            mode = request["mode"]
            duration = request["duration_ms"]
            delay = request.get("delay_ms", 0)
            if source not in set(USERS.values()) or mode not in ("healthy", "drop", "flap", "loss-delay"):
                raise ValueError("invalid bounded relay action")
            if not (0 <= duration <= 10000 and 0 <= delay <= 150):
                raise ValueError("relay fault timing outside bound")
            start = time.monotonic_ns()
            until = start + duration * 1_000_000
            RULES[source] = {"mode": mode, "until_ns": until, "delay_ms": delay}
            if mode == "drop":
                for client, (peer, server) in list(ACTIVE.items()):
                    if peer == source:
                        event("close", source=source, role=ROLE, port=client.get_extra_info("sockname")[1])
                        client.close()
                        server.close()
            event("rule", source=source, role=ROLE, mode=mode, duration_ms=duration,
                  start_ns=start, until_ns=until)
            await response(writer, 200, EVENTS[-1])
        elif method == "POST" and path == "/trace":
            TRACE = bool(json.loads(body)["active"])
            if TRACE:
                TRACE_EVENTS.clear()
            await response(writer, 200, {"active": TRACE})
        elif method == "GET" and path == "/trace":
            await response(writer, 200, TRACE_EVENTS)
        elif method == "GET" and urlsplit(path).path == "/events":
            query = parse_qs(urlsplit(path).query)
            since = int(query.get("since_ns", ["0"])[0])
            scoped = [row for row in EVENTS if row["at_ns"] >= since]
            await response(writer, 200, scoped[-1200:])
        else:
            await response(writer, 404, {})
    except (ValueError, KeyError, OSError, asyncio.IncompleteReadError, asyncio.TimeoutError):
        try:
            await response(writer, 400, {})
        except OSError:
            pass
    finally:
        writer.close()


async def main():
    servers = [await asyncio.start_server(proxy, "0.0.0.0", port) for port in sorted(PUBLIC_PORTS)]
    servers += [await asyncio.start_server(node_agent, "0.0.0.0", 7070),
                await asyncio.start_server(control, "0.0.0.0", 9070)]
    await asyncio.gather(*(server.serve_forever() for server in servers))


asyncio.run(main())
