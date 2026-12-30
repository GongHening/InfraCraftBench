"""Kernel TCP observations for the native Gloo store and delivery of a delayed launch."""
from __future__ import annotations

import hashlib
from ipaddress import ip_address
import json
import os
from pathlib import Path
import socket
import struct
import threading
import time

from .multinode_observe import identity


def _endpoint(text):
    address, port = text.split(":")
    data = b"".join(struct.pack("=I", int(address[index:index+8], 16))
                    for index in range(0, len(address), 8))
    ip = ip_address(data)
    if ip.version == 6 and ip.ipv4_mapped:
        ip = ip.ipv4_mapped
    return str(ip), int(port, 16)


def socket_inventory(pid, ticks):
    """Observe endpoints held by this process, never all sockets in its netns."""
    if identity(pid) != ticks:
        raise ProcessLookupError(pid)
    proc = Path("/proc") / str(pid)
    held = set()
    for fd in (proc / "fd").iterdir():
        try:
            target = os.readlink(fd)
        except FileNotFoundError:
            continue
        if target.startswith("socket:[") and target.endswith("]"):
            held.add(int(target[8:-1]))
    rows = []
    for protocol in ("tcp", "tcp6"):
        try:
            table = (proc / "net" / protocol).read_text()
        except FileNotFoundError:
            continue
        for line in table.splitlines()[1:]:
            cols = line.split()
            if len(cols) < 10 or int(cols[9]) not in held:
                continue
            rows.append({"inode": int(cols[9]), "protocol": protocol, "state": cols[3],
                         "local": _endpoint(cols[1]), "peer": _endpoint(cols[2]), "raw": line.strip()})
    if identity(pid) != ticks:
        raise ProcessLookupError(pid)
    return rows


def acknowledged_bytes(connection):
    """Linux tcp_info.tcpi_bytes_acked, a cumulative byte count including the SYN.

    Read it on the same socket before and after writing a single request, with
    no other writes or local shutdown in between. A successful send alone
    would only show that the bytes reached the local send queue.
    """
    info = connection.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, 128)
    return struct.unpack_from("=Q", info, 120)[0]


def local_store(rows, address):
    """Rank zero is a client of its own TCPStore. Gloo peer sockets alone do not suffice."""
    targets = {row["peer"] for row in rows if row["state"] == "01" and row["peer"][0] == address}
    matches = [(target, row) for target in targets for row in rows
               if row["state"] == "0A" and row["local"][1] == target[1]
               and row["local"][0] in ("::", "0.0.0.0", address)]
    return matches[0] if len(matches) == 1 else (None, None)


class RendezvousSockets:
    def __init__(self, audit, output):
        self.audit = audit
        self.output = Path(output)
        self.closed = threading.Event()
        self.thread = None
        self.observed = {}
        self.lock = threading.Lock()
        self.error = None

    def __enter__(self):
        self.stream = self.output.open("x", buffering=1)
        self.thread = threading.Thread(target=self.watch, daemon=True)
        self.thread.start()
        return self

    def watch(self):
        try:
            while not self.closed.wait(.05):
                with self.audit.lock:
                    attempts = list(self.audit.attempts.items())
                for key, attempt in attempts:
                    if key in self.observed or "end_ns" in attempt:
                        continue
                    target = None
                    if attempt["rank"] != 0:
                        target = next((row["target"] for row in self.observed.values()
                                       if row["attempt_id"] == attempt["attempt_id"] and row["rank"] == 0), None)
                        if target is None:
                            continue
                    pid, ticks = key
                    try:
                        rows = socket_inventory(pid, ticks)
                    except (FileNotFoundError, ProcessLookupError):
                        continue
                    server = []
                    if attempt["rank"] == 0:
                        node = self.audit.nodes[attempt["node"]]
                        target, listener = local_store(rows, node.net.addresses[node.name])
                        if target is None:
                            continue
                        server = [listener]
                    client = [row for row in rows if row["state"] == "01" and row["peer"] == target]
                    if not client:
                        continue
                    with self.lock:
                        row = {"at_ns": time.monotonic_ns(), "pid": pid, "start_time_ticks": ticks,
                               "attempt_id": attempt["attempt_id"], "rank": attempt["rank"],
                               "node": attempt["node"], "target": target,
                               "server": server, "client": client, "index": len(self.observed) + 1}
                        self.observed[key] = row
                        self.stream.write(json.dumps(row) + "\n")
        except Exception as error:
            self.error = error

    def bind(self, groups):
        if self.error:
            raise RuntimeError("could not observe native rendezvous sockets") from self.error
        with self.lock:
            observations = tuple(self.observed.values())
        owners = {}
        for record in observations:
            if record["rank"] == 0 and len(record["server"]) == 1:
                owners[record["attempt_id"]] = record
        for group in groups:
            hits = [record for record in observations
                    if record["pid"] == group["pid"] and record["attempt_id"] == group["attempt_id"]]
            if len(hits) != 1 or group["attempt_id"] not in owners:
                raise RuntimeError("no verified TCP store endpoints for native Gloo constructor")
            peer = hits[0]
            store = owners[group["attempt_id"]]
            if peer["target"] != store["target"]:
                raise RuntimeError("native Gloo ranks connect to different TCP stores")
            identity_fields = [store["pid"], store["start_time_ticks"], store["target"], store["server"][0]["inode"]]
            group["rendezvous_id"] = hashlib.sha256(json.dumps(identity_fields).encode()).hexdigest()
            group["socket_refs"] = [store["index"], peer["index"]]
        return groups

    def __exit__(self, *exc):
        self.closed.set()
        if self.thread is not None:
            self.thread.join()
        self.stream.close()
