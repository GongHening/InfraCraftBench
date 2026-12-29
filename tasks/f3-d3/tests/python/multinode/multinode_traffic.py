"""Private bridge packet receipts with host monotonic timestamp conversion."""
from __future__ import annotations

from bisect import bisect_right
from ipaddress import IPv4Address
import json
from pathlib import Path
import re
import select
import signal
import struct
import subprocess
import threading
import time


def clock_anchor():
    begin = time.monotonic_ns()
    wall = time.time_ns()
    end = time.monotonic_ns()
    return {"wall_ns": wall, "mono_ns": (begin + end) // 2, "uncertainty_ns": end - begin}


class BridgeTraffic:
    def __init__(self, bridge, network, directory):
        self.bridge, self.network = bridge, network
        self.directory = Path(directory)
        self.closed = threading.Event()
        self.anchors = []

    def __enter__(self):
        self.directory.mkdir(mode=0o700)
        self.anchor_log = (self.directory / "clock.jsonl").open("x", buffering=1)
        self.packet_path = self.directory / "worker-tcp.pcap"
        self.process = subprocess.Popen(
            ["tcpdump", "-n", "-i", self.bridge, "--time-stamp-precision=nano", "-s", "96", "-B", "16384",
             "-w", str(self.packet_path), "ip", "and", "tcp", "and", "net", str(self.network)],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        try:
            waiter = select.poll()
            waiter.register(self.process.stderr, select.POLLIN)
            if not waiter.poll(5000):
                raise RuntimeError("packet observer did not report readiness")
            self.readiness = self.process.stderr.readline()
            if "listening on" not in self.readiness:
                raise RuntimeError("packet observer failed: " + self.readiness)
            self.anchor()
            self.thread = threading.Thread(target=self.sample, daemon=True)
            self.thread.start()
            return self
        except BaseException:
            self.process.terminate()
            self.process.communicate(timeout=10)
            self.anchor_log.close()
            raise

    def anchor(self):
        record = clock_anchor()
        self.anchors.append(record)
        self.anchor_log.write(json.dumps(record) + "\n")

    def sample(self):
        while not self.closed.wait(.5):
            self.anchor()

    def finish(self):
        self.closed.set()
        self.thread.join()
        self.anchor()
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGINT)
        _, tail = self.process.communicate(timeout=15)
        log = self.readiness + tail
        (self.directory / "tcpdump.log").write_text(log)
        drops = re.search(r"(\d+) packets dropped by kernel", log)
        if self.process.returncode != 0 or drops is None or int(drops[1]):
            raise RuntimeError("the private bridge packet trace lost coverage")
        return self.packet_path

    def __exit__(self, *exc):
        try:
            if not self.closed.is_set():
                self.finish()
        finally:
            self.anchor_log.close()


def _clock(entries):
    if len(entries) < 2:
        raise RuntimeError("packet clock has insufficient calibration anchors")
    walls = [entry["wall_ns"] for entry in entries]
    if walls != sorted(set(walls)):
        raise RuntimeError("the host realtime clock jumped during packet capture")
    offsets = [entry["mono_ns"] - entry["wall_ns"] for entry in entries]
    if any(abs(a - b) >= 1_000_000 for a, b in zip(offsets, offsets[1:])):
        raise RuntimeError("realtime-to-monotonic packet clock drift is unbounded")

    def convert(wall_ns):
        position = min(max(bisect_right(walls, wall_ns), 1), len(walls) - 1)
        first, next_ = position - 1, position
        offset = offsets[first] + ((wall_ns - walls[first]) * (offsets[next_] - offsets[first])
                                    // (walls[next_] - walls[first]))
        return wall_ns + offset

    return convert


def tcp_packets(path, anchors):
    """Stream TCP data from a native Ethernet PCAP, preserving frame identities."""
    convert = _clock(anchors)
    magic = {b"\x4d\x3c\xb2\xa1": ("<", 1), b"\xa1\xb2\x3c\x4d": (">", 1),
             b"\xd4\xc3\xb2\xa1": ("<", 1000), b"\xa1\xb2\xc3\xd4": (">", 1000)}
    with Path(path).open("rb") as stream:
        header = stream.read(24)
        if len(header) != 24 or header[:4] not in magic:
            raise RuntimeError("packet capture has no supported PCAP header")
        order, scale = magic[header[:4]]
        if struct.unpack_from(order + "I", header, 20)[0] != 1:
            raise RuntimeError("packet capture is not native Ethernet")
        record = struct.Struct(order + "IIII")
        frame = 0
        while raw := stream.read(record.size):
            if len(raw) != record.size:
                raise RuntimeError("truncated packet record header")
            seconds, fraction, captured, wire = record.unpack(raw)
            data = stream.read(captured)
            frame += 1
            if len(data) != captured:
                raise RuntimeError("truncated packet capture body")
            if captured < 54 or data[12:14] != b"\x08\x00" or data[23] != 6:
                continue
            ip_len = (data[14] & 15) * 4
            if len(data) < 14 + ip_len + 20:
                raise RuntimeError("packet snap length truncated the TCP header")
            total = int.from_bytes(data[16:18], "big")
            flags, = struct.unpack_from("!H", data, 20)
            # Fragmented IPv4 would require additional reassembly before reducing traffic.
            if flags & 0x3fff:
                raise RuntimeError("unexpected fragmented TCP in the private worker bridge")
            transport = 14 + ip_len
            src_port, dst_port, seq = struct.unpack_from("!HHI", data, transport)
            tcp_len = (data[transport + 12] >> 4) * 4
            yield {"frame": frame, "at_ns": convert(seconds * 1_000_000_000 + fraction * scale),
                   "source": str(IPv4Address(data[26:30])), "target": str(IPv4Address(data[30:34])),
                   "source_port": src_port, "target_port": dst_port, "sequence": seq,
                   "payload_bytes": max(0, total - ip_len - tcp_len), "wire_bytes": wire}


def _covered_bytes(rows):
    end = 0
    for start, finish in sorted((row["offset"], row["offset"] + row["bytes"]) for row in rows):
        if start > end:
            return None
        end = max(end, finish)
    return end


def gradient_collectives(audit_rows, native_rows, packets, addresses, *, native_file, packet_file):
    """Correlate actual unbound-buffer ranges to TCP payload on the worker bridge."""
    active, completed, by_pid = {}, [], {}
    worker_addresses = {ip for node, ip in addresses.items() if node.startswith("worker-")}
    for row in audit_rows:
        record = row["record"]
        if record["event"] == "step_begin":
            active[row["pid"], record["step"]] = row
        elif record["event"] == "step_end":
            began = active.pop((row["pid"], record["step"]), None)
            if began is None or began["node"] != row["node"]:
                raise RuntimeError("no monotonic audit interval for a Gloo collective")
            item = {"start_ns": began["at_ns"], "stop_ns": row["at_ns"], "pid": row["pid"],
                    "attempt_id": record["attempt_id"], "rank": record["rank"], "step": record["step"],
                    "node": row["node"], "native": [], "packets": {}}
            completed.append(item)
            by_pid.setdefault(row["pid"], []).append(item)
    starts = {pid: [step["start_ns"] for step in steps] for pid, steps in by_pid.items()}
    for row in native_rows:
        windows = starts.get(row["pid"])
        if not windows:
            continue
        position = bisect_right(windows, row["at_ns"]) - 1
        if position >= 0:
            interval = by_pid[row["pid"]][position]
            if row["at_ns"] <= interval["stop_ns"]:
                interval["native"].append(row)

    by_source = {}
    for step in completed:
        choices = {}
        for call in step["native"]:
            choices.setdefault((call["tag"], call["buffer"]), []).append(call)
        lengths = [(size, rows) for rows in choices.values() if (size := _covered_bytes(rows))]
        if not lengths:
            raise RuntimeError(f"no complete Gloo buffer range for rank {step['rank']} step {step['step']}")
        size, rows = max(lengths, key=lambda group: group[0])
        if sum(other == size for other, _ in lengths) != 1:
            raise RuntimeError("ambiguous logical Gloo buffer extent")
        step["bytes"], step["native"] = size, rows
        by_source.setdefault(addresses[step["node"]], []).append(step)
    source_starts = {ip: [row["start_ns"] for row in values] for ip, values in by_source.items()}

    for packet in packets:
        ip, peer = packet["source"], packet["target"]
        if ip not in source_starts or peer not in worker_addresses or ip == peer or not packet["payload_bytes"]:
            continue
        index = bisect_right(source_starts[ip], packet["at_ns"]) - 1
        if index < 0:
            continue
        step = by_source[ip][index]
        native_start = step["native"][0]["at_ns"]
        if packet["at_ns"] > step["stop_ns"] or packet["at_ns"] < native_start - 1_000_000:
            continue
        key = peer, packet["source_port"], packet["target_port"], packet["sequence"], packet["payload_bytes"]
        step["packets"].setdefault(key, packet)

    observations = []
    for step in completed:
        native = step["native"]
        payloads = list(step["packets"].values())
        sent = sum(call["bytes"] for call in native)
        captured = sum(packet["payload_bytes"] for packet in payloads)
        if not payloads or not sent <= captured <= sent * 1.05:
            raise RuntimeError(f"worker packet payload does not corroborate native Gloo sends for "
                               f"rank {step['rank']} step {step['step']}: {captured} versus {sent}")
        end = max(payloads, key=lambda row: row["at_ns"])
        observations.append({"attempt_id": step["attempt_id"], "rank": step["rank"], "step": step["step"],
                             "end_ns": end["at_ns"], "bytes": step["bytes"],
                             "trace_ref": {"ranges": native_file, "native_lines": [row["line"] for row in native],
                                           "pcap": packet_file, "last_frame": end["frame"]},
                             "observed_tcp_payload_bytes": captured, "native_tcp_payload_bytes": sent})
    return observations
