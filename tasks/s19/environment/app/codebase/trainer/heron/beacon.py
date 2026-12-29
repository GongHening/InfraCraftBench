# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Shared-memory progress beacon read by the node's heron-watchdog sidecar.

Layout v1 (little-endian, 64-byte file):

    magic   4s   b"HBCN"
    version u16  1
    stage   u16
    pid     u32
    step    u64  last completed optimizer step + 1 (0 before the first)
    heartbeat_ns u64  CLOCK_MONOTONIC, refreshed by a background thread
    progress_ns  u64  CLOCK_MONOTONIC of the last completed step

The watchdog maps the same file read-only (watchdog/src/beacon.h).
"""
from __future__ import annotations

import mmap
import os
from pathlib import Path
import struct
import threading
import time

MAGIC = b"HBCN"
VERSION = 1
LAYOUT = struct.Struct("<4sHHIQQQ")
FILE_SIZE = 64
HEARTBEAT_INTERVAL_S = 1.0


def beacon_path(directory: Path, stage: int) -> Path:
    return Path(directory) / ("stage-%d.beacon" % stage)


def pack(stage: int, pid: int, step: int, heartbeat_ns: int, progress_ns: int) -> bytes:
    return LAYOUT.pack(MAGIC, VERSION, stage, pid, step, heartbeat_ns, progress_ns)


def unpack(data: bytes) -> dict:
    magic, version, stage, pid, step, heartbeat_ns, progress_ns = LAYOUT.unpack_from(data)
    if magic != MAGIC:
        raise ValueError("not a heron beacon")
    return {"version": version, "stage": stage, "pid": pid, "step": step,
            "heartbeat_ns": heartbeat_ns, "progress_ns": progress_ns}


class Beacon:
    """Writer side. Safe to call mark_step from the training thread."""

    def __init__(self, directory: Path, stage: int):
        self.path = beacon_path(directory, stage)
        self.stage = stage
        self.pid = os.getpid()
        self._step = 0
        self._progress_ns = time.monotonic_ns()
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = None
        self._map = None
        self._fd = None

    def open(self) -> "Beacon":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        os.ftruncate(self._fd, FILE_SIZE)
        self._map = mmap.mmap(self._fd, FILE_SIZE)
        self._write(time.monotonic_ns())
        self._thread = threading.Thread(target=self._heartbeat, name="heron-beacon", daemon=True)
        self._thread.start()
        return self

    def _write(self, now_ns: int) -> None:
        with self._lock:
            self._map[0:LAYOUT.size] = pack(self.stage, self.pid, self._step, now_ns, self._progress_ns)

    def _heartbeat(self) -> None:
        while not self._stop.wait(HEARTBEAT_INTERVAL_S):
            self._write(time.monotonic_ns())

    def mark_step(self, completed_step: int) -> None:
        with self._lock:
            self._step = completed_step + 1
            self._progress_ns = time.monotonic_ns()
        self._write(time.monotonic_ns())

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2)
        if self._map is not None:
            self._map.close()
        if self._fd is not None:
            os.close(self._fd)
        self._map = self._fd = self._thread = None
