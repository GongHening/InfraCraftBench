"""Canary micro-benchmarks around latency tests (spec §11.3 step 7).

Before and after every statistical (SLO) test run the grader measures the machine: single-core
hashing speed on the SUT's and on the load generator's CPUs, memory copy bandwidth, fdatasync
latency on the grader's scratch file system, and TCP loopback round-trip time; and it reads the
pressure-stall counters (PSI). If any measure drifts by more than 10% between the two canaries, the
latency measurement in between cannot be trusted: with enforcement on, the run is an infrastructure
error and is repeated; with enforcement off (development hosts shared with other work), the drift
is only recorded.

Each canary takes about two seconds.
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

DRIFT_LIMIT = 0.10
_CPU_BYTES = 32 << 20
_MEM_BYTES = 256 << 20


def _pinned(cpu: int, code: str) -> float:
    """Run a measurement in a fresh interpreter pinned to one CPU; returns its printed float."""
    p = subprocess.run(["taskset", "-c", str(cpu), sys.executable, "-c", code], capture_output=True, text=True,
                       timeout=60)
    return float(p.stdout.strip())


_HASH = f"""
import hashlib, time
b = b"\\x5a" * {_CPU_BYTES}
hashlib.sha256(b[:1 << 20]).digest()
best = 0.0
for _ in range(3):
    t = time.perf_counter(); hashlib.sha256(b).digest(); best = max(best, {_CPU_BYTES} / (time.perf_counter() - t))
print(best / 1e6)
"""

_MEMCPY = f"""
import time
src = bytearray({_MEM_BYTES}); dst = bytearray({_MEM_BYTES})
best = 0.0
for _ in range(3):
    t = time.perf_counter(); dst[:] = src; best = max(best, {_MEM_BYTES} / (time.perf_counter() - t))
print(best / 1e9)
"""


def _fsync_us(directory: Path, n: int = 100) -> dict[str, float]:
    fd, path = tempfile.mkstemp(dir=directory, prefix="canary-")
    lat = []
    try:
        block = os.urandom(4096)
        for i in range(n):
            os.pwrite(fd, block, (i % 64) * 4096)
            t = time.perf_counter()
            os.fdatasync(fd)
            lat.append((time.perf_counter() - t) * 1e6)
    finally:
        os.close(fd)
        os.unlink(path)
    lat.sort()
    return {"p50": round(lat[len(lat) // 2], 1), "p99": round(lat[int(len(lat) * 0.99) - 1], 1)}


def _loopback_us(n: int = 2000) -> dict[str, float]:
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)

    def echo() -> None:
        c, _ = srv.accept()
        c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        while (d := c.recv(64)):
            c.sendall(d)
        c.close()

    th = threading.Thread(target=echo, daemon=True)
    th.start()
    cl = socket.create_connection(srv.getsockname())
    cl.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    lat = []
    for _ in range(n):
        t = time.perf_counter()
        cl.sendall(b"x" * 32)
        cl.recv(64)
        lat.append((time.perf_counter() - t) * 1e6)
    cl.close()
    srv.close()
    lat.sort()
    return {"p50": round(lat[len(lat) // 2], 1), "p99": round(lat[int(len(lat) * 0.99) - 1], 1)}


def _psi() -> dict[str, Any]:
    out: dict[str, Any] = {}
    for res in ("cpu", "memory", "io"):
        try:
            for line in Path(f"/proc/pressure/{res}").read_text().splitlines():
                kind, *fields = line.split()
                vals = dict(f.split("=") for f in fields)
                out[f"{res}_{kind}_avg10"] = float(vals["avg10"])
                out[f"{res}_{kind}_total_us"] = int(vals["total"])
        except OSError:
            pass
    return out


def measure(sut_cpu: int, grader_cpu: int, scratch: Path) -> dict[str, Any]:
    t0 = time.monotonic()
    return {
        "t_mono_ns": time.monotonic_ns(),
        "sha256_mbps_sut_cpu": round(_pinned(sut_cpu, _HASH), 1),
        "sha256_mbps_grader_cpu": round(_pinned(grader_cpu, _HASH), 1),
        "memcpy_gbps": round(_pinned(grader_cpu, _MEMCPY), 2),
        "fdatasync_us": _fsync_us(scratch),
        "loopback_rtt_us": _loopback_us(),
        "psi": _psi(),
        "seconds": round(time.monotonic() - t0, 2),
    }


def drift(before: dict[str, Any], after: dict[str, Any]) -> dict[str, float]:
    """Relative change of each throughput and median latency between two canaries."""
    pairs = {
        "sha256_sut_cpu": (before["sha256_mbps_sut_cpu"], after["sha256_mbps_sut_cpu"]),
        "sha256_grader_cpu": (before["sha256_mbps_grader_cpu"], after["sha256_mbps_grader_cpu"]),
        "memcpy": (before["memcpy_gbps"], after["memcpy_gbps"]),
        "fdatasync_p50": (before["fdatasync_us"]["p50"], after["fdatasync_us"]["p50"]),
        "loopback_p50": (before["loopback_rtt_us"]["p50"], after["loopback_rtt_us"]["p50"]),
    }
    return {k: round(abs(b - a) / a, 3) if a else 0.0 for k, (a, b) in pairs.items()}


if __name__ == "__main__":   # python -m cbtools.runtime.canary SUT_CPU GRADER_CPU [SCRATCH_DIR]
    m = measure(int(sys.argv[1]), int(sys.argv[2]), Path(sys.argv[3] if len(sys.argv) > 3 else tempfile.gettempdir()))
    print(json.dumps(m, indent=2))
