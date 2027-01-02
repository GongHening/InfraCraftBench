# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Checks that add assertions of this task to a local suite entry."""

from __future__ import annotations

import fcntl
import socket
import struct
import termios
import threading
import time

from cbtools import kvp
from native_grader import results
from cbtools.runtime import containers

import flt
import ops
import pub
from _common import judge_slo, run_load

GETS, PUTS = 64, 48            # 112 requests, within the 128 a server has to accept
BACKLOG = 16 << 20             # REQ-F1-RES-003 allows one more frame between checks


def _on_node(ctx, *command: str) -> str:
    return containers.sh("docker", "exec", ctx.cluster.nodes[0].container, *command, check=False).stdout


def _sockets(ctx) -> list[dict]:
    """The TCP sockets of the node: local and remote port, state (0A is LISTEN) and bytes not yet read."""
    out = []
    for line in _on_node(ctx, "cat", "/proc/net/tcp", "/proc/net/tcp6").splitlines():
        field = line.split()
        if len(field) > 4 and field[0].rstrip(":").isdigit():
            out.append({"port": int(field[1].rsplit(":", 1)[1], 16), "peer": int(field[2].rsplit(":", 1)[1], 16),
                        "state": field[3], "unread": int(field[4].split(":")[1], 16),
                        "outgoing": int(field[4].split(":")[0], 16)})
    return out


# ---------------------------------------------------------------- F1-D2-FLT-004
def slow_reader(ctx):
    """REQ-F1-RES-003: the memory and service of slow readers, then the point where the server stops reading, and
    REQ-F1-SEM-001 for values that are overwritten before their reader has taken them."""
    flt.slow_reader(ctx)
    reading_stops(ctx, [ctx.key(b"big%02d" % i) for i in range(GETS)], bytes(range(256)) * 4096)


def reading_stops(ctx, keys: list[bytes], value: bytes) -> None:
    """One client asks for 64 MiB, reads nothing and goes on sending 48 PUTs of 1 MiB.

    A PUT that another connection can see has been processed and is no backlog, so a server may execute PUTs
    ahead of the GETs it cannot answer. The bytes it has read of the other PUTs are what it holds back.

    Overwrite the keys before the client sends its PUTs. Every GET returning an old version had a result
    by then. Subtract an upper bound on bytes handed to the socket to count only provably unwritten bytes."""
    s = ctx.schema
    new = [ctx.key(b"behind%02d" % i) for i in range(PUTS)]
    frames = [s.request("PUT", 1000 + i, {"Key": key, "Value": value}) for i, key in enumerate(new)]
    gets = b"".join(s.request("GET", 2000 + i, {"Key": key}) for i, key in enumerate(keys))
    changed = value[::-1]          # another byte at every position
    answers = {}                   # RequestId of a GET: the versions and values it may return
    with ctx.connect() as c:
        c.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 16)
        c.send(gets)
        _settled(lambda: bytes_read(ctx, c.sock, len(gets)))
        stream = memoryview(b"".join(frames))
        with ctx.connect(timeout=30) as other:
            for i, key in enumerate(keys):
                r = other.put(key, changed)
                ctx.check(r.ok, f"PUT of a key while a client does not read its responses to GETs of it: {r.status}")
                answers[2000 + i] = ((r["Version"] - 1, value), (r["Version"], changed))
            sent = _send_until_stalled(c.sock, stream)
            read = max(0, _settled(lambda: bytes_read(ctx, c.sock, len(gets) + sent)) - len(gets))
            written = bytes_written(ctx, c.sock)
            done = sum(other.get(key).ok for key in new)
        c.sock.settimeout(60)
        rest = threading.Thread(target=_send_rest, args=(c.sock, stream[sent:]), daemon=True)
        rest.start()
        pending = set(answers) | set(range(1000, 1000 + PUTS))
        old = 0
        for _ in range(len(pending)):
            r = c.recv_response(timeout=30)
            rid = r.request_id
            ctx.check(rid in pending, f"unknown or duplicate response {rid} after reading resumed")
            pending.remove(rid)
            ctx.check(r.ok, f"request {rid} of the client that had stopped reading: {r.status}")
            ctx.check(r.message == ("GET" if rid in answers else "PUT"), f"wrong operation for response {rid}")
            if rid in answers:
                received = (r["Version"], r["Value"])
                ctx.check(received in answers[rid],
                          f"GET {rid} returned version {r['Version']} with bytes that are not the value of this "
                          "version; another client had overwritten the key before the response was read (REQ-F1-SEM-001)")
                old += received == answers[rid][0]
        rest.join(timeout=30)
    reply_size = len(s.response("GET", 0, "OK", {"Version": 1, "Value": value}))
    check_backlog(ctx, read, done, len(frames[0]), old * reply_size, written)


def check_backlog(ctx, read, done, frame, replies, written):
    held = max(0, read - done * frame)
    unwritten = max(0, replies - written)
    ctx.note("reading_stops", {"put_bytes_read": read, "puts_processed": done, "held_bytes": held,
                               "old_response_bytes": replies, "written_upper_bound": written,
                               "unwritten_lower_bound": unwritten})
    # If the earlier replies alone exceeded the limit, no subsequent PUT
    # bytes could be read. Otherwise allow the whole frame crossing the limit.
    ctx.check(not read or (unwritten <= BACKLOG and held + unwritten <= BACKLOG + frame),
              f"the server read on with {held} bytes of requests it had not processed and at least "
              f"{unwritten} bytes of unwritten responses (16 MiB plus at most one frame)")


def _send_until_stalled(sock: socket.socket, data: memoryview, stall_s: float = 2.0) -> int:
    """Send as much as the connection takes; stop when it has taken nothing for stall_s. Returns the bytes sent."""
    sock.setblocking(False)
    sent, last = 0, time.monotonic()
    while sent < len(data) and time.monotonic() - last < stall_s:
        try:
            sent += sock.send(data[sent:sent + (1 << 20)])
            last = time.monotonic()
        except BlockingIOError:
            time.sleep(0.02)
    return sent


def _send_rest(sock: socket.socket, data: memoryview) -> None:
    try:
        sock.sendall(data)
    except OSError:
        pass   # the responses that stay out fail the check


def bytes_read(ctx, sock: socket.socket, sent: int) -> int:
    """What the server process has read of the bytes sent: all but those still in one of the two kernels."""
    unacknowledged = struct.unpack("i", fcntl.ioctl(sock, termios.TIOCOUTQ, bytes(4)))[0]
    return sent - unacknowledged - _server_socket(ctx, sock)["unread"]


def bytes_written(ctx, sock: socket.socket) -> int:
    """Upper bound for replies handed to TCP while the client has read nothing.
    Sample the server first. Every byte it has written is either still queued
    there or already received by the client. Unacknowledged bytes may count twice."""
    outgoing = _server_socket(ctx, sock)["outgoing"]
    received = struct.unpack("i", fcntl.ioctl(sock, termios.FIONREAD, bytes(4)))[0]
    return outgoing + received


def _server_socket(ctx, sock: socket.socket) -> dict:
    client, server = sock.getsockname()[1], sock.getpeername()[1]
    matches = [row for row in _sockets(ctx) if (row["port"], row["peer"]) == (server, client)]
    ctx.check(len(matches) == 1, "expected one server socket for the client that was not reading its responses")
    return matches[0]


def _settled(measure, interval_s: float = 1.0, timeout_s: float = 10.0) -> int:
    """The value of measure() once two measurements in a row agree, or the last one."""
    deadline = time.monotonic() + timeout_s
    value = measure()
    while time.monotonic() < deadline:
        time.sleep(interval_s)
        value, before = measure(), value
        if value == before:
            break
    return value


# ---------------------------------------------------------------- F1-D2-OPS-003
def deploy_contract(ctx):
    """REQ-F1-DEP-001 with the reserved ports and variables and the deliverables (spec Sections 10 and 11)."""
    deliverables(ctx, ctx.cluster.app_dir)
    reserved_names(ctx)
    ops.deploy_contract(ctx)


def deliverables(ctx, tree) -> None:
    ctx.check((tree / "selftest.sh").is_file(), "selftest.sh is missing")
    _, problem = results.load_status(tree / "STATUS.yaml", ctx.pkg / "task/interfaces/status.schema.json")
    ctx.check(problem is None, problem)


def reserved_names(ctx) -> None:
    for address in ctx.endpoints["services"]["kv"]:
        with kvp.connect(ctx.schema, address) as c:
            ctx.check(c.ping().ok, f"PING on the listed kv address {address}")
    node, reserved = ctx.cluster.nodes[0], ctx.params["reserved"]
    # The node agent itself listens on its port.
    ports = set(reserved["ports"]) - {reserved["node_agent_port"]}
    bound = sorted({row["port"] for row in _sockets(ctx) if row["state"] == "0A"} & ports)
    ctx.check(not bound, f"the server listens on reserved ports: {bound}")
    given = {"IDD_NODE": node.name, "IDD_NODES_API": f"{node.name}={node.agent_url}",
             "IDD_NODE_TOKEN": ctx.cluster.deployment_token, "IDD_DATA_DIR": "/data",
             "IDD_APP_DIR": containers.APP_MOUNT, "IDD_TMP_DIR": "/tmp", "OTEL_EXPORTER_OTLP_ENDPOINT": ""}
    for name, service in ctx.procstat()["services"].items():
        for pid in service["pids"] or []:
            for entry in _on_node(ctx, "cat", f"/proc/{pid}/environ").split("\0"):
                variable, _, value = entry.partition("=")
                ctx.check(given.get(variable, value) == value, f"a process of service {name} runs with its own {variable}")


# Standalone diagnostic for the public examples and SCAN latency.
def public_tests(ctx):
    """The public tests, then REQ-F1-SLO-002 (SHOULD) over a short window."""
    pub.public_tests(ctx)
    limit = float(ctx.cal["p99_E_ms"])
    summary = run_load(ctx, "WL-F1-E", float(ctx.cal["rate_E"]), {"SCAN": limit, "PUT": limit}, window=60, warmup=10)
    judge_slo(ctx, summary, ["SCAN"], {"OK"}, "WL-F1-E")
