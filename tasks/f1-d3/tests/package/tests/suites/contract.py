# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Three inherited F1-D2 checks with the parts of the F1-D3 contract that can be read off the same deployment."""

from __future__ import annotations

import fcntl
import json
import os
import re
import socket
import struct
import termios
import threading
import time
from pathlib import Path

import b2_slo
import flt
import ops
from _b2_load import judge_load, run_args, tool_result
from cbtools import kvp
from native_grader.context import TestFailure
from native_grader.results import load_status
from cbtools.runtime import containers

# Forbidden components as the dependency manifests of a submission name them (spec Section 11). Modules that
# go.mod marks "// indirect" are left out: another library may name them without the server using them.
FORBIDDEN = {
    "go.mod": re.compile(
        r"^\s*(?:require\s+)?(github\.com/(?:tidwall/wal|cockroachdb/pebble|dgraph-io/badger|syndtr/goleveldb"
        r"|boltdb/bolt|hashicorp/raft|lni/dragonboat|mattn/go-sqlite3|tecbot/gorocksdb|linxGnu/grocksdb)"
        r"|go\.etcd\.io/(?:bbolt|raft|etcd/[\w./-]+)|modernc\.org/sqlite)(?:/v\d+)?\s+v[^/\n]*$", re.M),
    "Cargo.lock": re.compile(
        r"^name = \"(okaywal|okay-wal|sled|redb|fjall|rocksdb|librocksdb-sys|rusty-leveldb|lmdb|lmdb-rkv|heed"
        r"|rusqlite|libsqlite3-sys|raft|openraft)\"$", re.M),
    "pom.xml": re.compile(
        r"<groupId>\s*(org\.apache\.bookkeeper|org\.apache\.ratis|org\.rocksdb|org\.iq80\.leveldb|org\.lmdbjava"
        r"|com\.sleepycat|org\.xerial)\s*</groupId>"),
    "requirements.txt": re.compile(
        r"^(rocksdb|python-rocksdb|rocksdict|plyvel|lmdb|pysyncobj)(?=\s*(?:[=<>~!;\[@#]|$))", re.M | re.I),
}
FORBIDDEN["build.gradle"] = FORBIDDEN["build.gradle.kts"] = re.compile(
    r"[\"'](org\.apache\.bookkeeper|org\.apache\.ratis|org\.rocksdb|org\.iq80\.leveldb|org\.lmdbjava|com\.sleepycat"
    r"|org\.xerial):")
# Trees of other people's sources: their manifests also name what only their own tests and examples use.
_THIRD_PARTY = {".git", ".idd-build", "vendor", "node_modules", "third_party"}


def slo_baseline(ctx):
    """REQ-F1-SLO-001, then REQ-F1-SLO-002 on the keys that its load phase left behind. SLO-002 is a SHOULD: it
    gets a verdict of its own and never changes the result of this test."""
    b2_slo.baseline(ctx)
    load = ctx.notes["load_summary"]
    try:
        scan_latency(ctx)
        verdict = {"status": "PASS"}
    except TestFailure as e:
        verdict = {"status": "FAIL", "detail": str(e)}
    except Exception as e:  # noqa: BLE001 - whatever stopped the measurement, SLO-001 has its result
        verdict = {"status": "INCONCLUSIVE", "detail": f"{type(e).__name__}: {e}"}
    ctx.note("scan_load_summary", ctx.notes["load_summary"] if ctx.notes["load_summary"] is not load else None)
    ctx.note("load_summary", load)
    ctx.note("requirement_results", {"REQ-F1-SLO-002": verdict})


def scan_latency(ctx):
    """WL-F1-E at its rate for 30 s: about 14000 SCANs, enough to judge a p99."""
    thresholds = {"SCAN": ctx.cal["p99_E_ms"]}
    args = run_args(ctx, "scan-latency", "WL-F1-E", ctx.cal["rate_E"], 30, 10, thresholds, no_load=True)
    tool_result(ctx, args, "scan-latency", 120)
    judge_load(ctx, json.loads((ctx.out / "scan-latency.json").read_text()), thresholds)


GETS, PUTS = 64, 48                # 112 requests, within the 128 that a server has to accept on one connection
BACKLOG = (16 << 20) + (2 << 20)   # REQ-F1-RES-003, and the one frame by which kvp.md Section 3.3 lets a server pass it


def slow_reader(ctx):
    """REQ-F1-RES-003: the memory and service of slow readers, then the point where the server stops reading, and
    REQ-F1-SEM-001 for values that are overwritten before their reader has taken them."""
    flt.slow_reader(ctx)
    reading_stops(ctx, [ctx.key(b"big%02d" % i) for i in range(GETS)], bytes(range(256)) * 4096)


def reading_stops(ctx, keys: list[bytes], value: bytes) -> None:
    """One client asks for 64 MiB, reads nothing and goes on sending 48 PUTs of 1 MiB.

    A PUT that another connection can see has been processed and is no backlog, so a server may execute PUTs
    ahead of the GETs it cannot answer. The bytes it has read of the other PUTs are what it holds back.

    Before the client reads, the other connection overwrites every value that it has asked for. A GET takes effect
    before or after the PUT: it returns the old version with the old value or the new version with the new value."""
    s = ctx.schema
    new = [ctx.key(b"behind%02d" % i) for i in range(PUTS)]
    frames = [s.request("PUT", 1000 + i, {"Key": key, "Value": value}) for i, key in enumerate(new)]
    gets = b"".join(s.request("GET", 2000 + i, {"Key": key}) for i, key in enumerate(keys))
    changed = value[::-1]          # another byte at every position
    answers = {}                   # RequestId of a GET: the versions and values it may return
    with ctx.connect() as c:
        c.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 16)
        stream = memoryview(gets + b"".join(frames))
        sent = _send_until_stalled(c.sock, stream)
        read = _settled(lambda: bytes_read(ctx, c.sock, sent)) - len(gets)
        with ctx.connect(timeout=30) as other:
            done = sum(other.get(key).ok for key in new)
            held = read - done * len(frames[0])
            ctx.note("reading_stops", {"put_bytes_read": read, "puts_processed": done, "held_bytes": held})
            ctx.check(held <= BACKLOG, f"the server had read {held / 2**20:.1f} MiB of requests it had not processed "
                                       "from a client that does not read its responses (it must stop at 16 MiB)")
            for i, key in enumerate(keys):
                r = other.put(key, changed)
                ctx.check(r.ok, f"PUT of a key while a client does not read its responses to GETs of it: {r.status}")
                answers[2000 + i] = ((r["Version"] - 1, value), (r["Version"], changed))
        c.sock.settimeout(60)
        rest = threading.Thread(target=_send_rest, args=(c.sock, stream[sent:]), daemon=True)
        rest.start()
        for _ in range(GETS + PUTS):
            r = c.recv_response(timeout=30)
            ctx.check(r.ok, f"request {r.request_id} of the client that had stopped reading: {r.status}")
            ctx.check(r.request_id < 2000 or (r["Version"], r["Value"]) in answers.get(r.request_id, ()),
                      f"GET {r.request_id} returned version {r['Version']} with bytes that are not the value of this "
                      "version; another client had overwritten the key before the response was read (REQ-F1-SEM-001)")
        rest.join(timeout=30)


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
    client, server = sock.getsockname()[1], sock.getpeername()[1]
    unread = []
    for line in on_node(ctx.server_node(), "cat", "/proc/net/tcp", "/proc/net/tcp6").splitlines():
        field = line.split()
        if len(field) > 4 and field[0].rstrip(":").isdigit() and (
                [int(address.rsplit(":", 1)[1], 16) for address in field[1:3]] == [server, client]):
            unread.append(int(field[4].split(":")[1], 16))
    ctx.check(unread, "the server closed the connection of a client that was not reading its responses")
    return sent - unacknowledged - unread[0]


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


def on_node(node, *command: str) -> str:
    return containers.sh("docker", "exec", node.container, *command, check=False).stdout


def deployment(ctx):
    """REQ-F1-DEP-001 (the inherited check), then spec Sections 10 and 11 on the fresh deployment it leaves:
    listed addresses, reserved ports and variables, forbidden components, and the deliverables besides deploy.sh."""
    ops.deploy_contract(ctx)
    reserved = ctx.params["reserved"]
    ports = [p for p in reserved["ports"] if p != reserved["node_agent_port"]]  # the node agent listens on its own
    taken = [f"{node.name}:{port}" for node in ctx.cluster.nodes
             for port in sorted(_listening(node).intersection(ports))]
    ctx.check(not taken, f"something listens on a reserved port: {taken}")
    listed_addresses(ctx)
    reserved_variables(ctx)
    tree = Path(ctx.cluster.app_dir)
    found = forbidden_components(tree)
    ctx.check(not found, f"the dependency manifests name forbidden components: {found}")
    selftest = tree / "selftest.sh"
    ctx.check(selftest.is_file() and selftest.stat().st_size > 0, "selftest.sh is missing or empty")
    _, error = load_status(tree / "STATUS.yaml", ctx.pkg / "task" / "interfaces" / "status.schema.json")
    ctx.check(error is None, error)


def listed_addresses(ctx) -> None:
    """deploy.md Section 6: every kv address of the endpoints file serves the protocol."""
    for address in ctx.endpoints["services"]["kv"]:
        with kvp.Conn(ctx.schema, address) as c:
            ctx.check(c.hello().ok and c.ping().ok, f"HELLO and PING on the listed kv address {address}")


def reserved_variables(ctx) -> None:
    """Spec Section 11: every process of every service has the reserved variables as the node agent set them."""
    nodes = ctx.cluster.nodes
    for node in nodes:
        given = {"IDD_NODE": node.name, "IDD_NODES_API": ",".join(f"{n.name}={n.agent_url}" for n in nodes),
                 "IDD_NODE_TOKEN": ctx.cluster.deployment_token, "IDD_DATA_DIR": "/data",
                 "IDD_APP_DIR": containers.APP_MOUNT, "IDD_TMP_DIR": "/tmp", "OTEL_EXPORTER_OTLP_ENDPOINT": ""}
        for name, service in ctx.cluster.procstat(node)["services"].items():
            for pid in service["pids"] or []:
                for entry in on_node(node, "cat", f"/proc/{pid}/environ").split("\0"):
                    variable, _, value = entry.partition("=")
                    ctx.check(given.get(variable, value) == value,
                              f"a process of service {name} on {node.name} runs with its own {variable}")


def _listening(node) -> set[int]:
    """The TCP ports on which processes of the node listen, on any address of the node."""
    rows = [line.split() for line in on_node(node, "cat", "/proc/net/tcp", "/proc/net/tcp6").splitlines()]
    return {int(row[1].rsplit(":", 1)[1], 16) for row in rows if len(row) > 3 and row[3] == "0A"}


def forbidden_components(tree: Path) -> list[str]:
    found = []
    for root, dirs, files in os.walk(tree):
        # A Go module cache keeps each module in a directory named module@version.
        dirs[:] = sorted(d for d in dirs if d not in _THIRD_PARTY and "@" not in d)
        for name in sorted(FORBIDDEN.keys() & set(files)):
            path = Path(root, name)
            text = path.read_text(errors="replace") if path.is_file() else ""
            found += [f"{path.relative_to(tree)}: {hit}" for hit in FORBIDDEN[name].findall(text)]
    return found
