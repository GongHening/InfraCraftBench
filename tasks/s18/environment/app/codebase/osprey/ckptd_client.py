# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Client for the node-local ckptd writer (OSPW framed protocol, see ckptd/README.md).

Frame: magic u32 'OSPW' | type u8 | flags u8 | reserved u16 | request_id u32 |
length u32, little-endian, followed by ``length`` payload bytes.
"""
from __future__ import annotations

import itertools
import json
import logging
import os
import socket
import struct
import time

LOG = logging.getLogger("osprey.ckptd")
FRAME = struct.Struct("<IBBHII")
MAGIC = 0x5753504F
BEGIN, DATA, END, PING, STATS, ABORT = 1, 2, 3, 4, 5, 6
ACK, ERROR, PONG = 0x81, 0x82, 0x84
CHUNK = 8 * 1024 * 1024
ACK_TIMEOUT = 30.0
ATTEMPTS = 3
_request_ids = itertools.count(int.from_bytes(os.urandom(2), "little") << 8)


class WriterError(OSError):
    pass


def frame(kind: int, request_id: int, payload: bytes = b"", flags: int = 0) -> bytes:
    return FRAME.pack(MAGIC, kind, flags, 0, request_id, len(payload)) + payload


def _recv_exact(sock: socket.socket, count: int) -> bytes:
    chunks, remaining = [], count
    while remaining:
        chunk = sock.recv(min(remaining, 1 << 20))
        if not chunk:
            raise WriterError("ckptd closed the connection")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def read_frame(sock: socket.socket) -> tuple[int, int, bytes]:
    magic, kind, _flags, _reserved, request_id, length = FRAME.unpack(_recv_exact(sock, FRAME.size))
    if magic != MAGIC:
        raise WriterError("bad frame magic from ckptd")
    return kind, request_id, _recv_exact(sock, length)


class CkptdClient:
    def __init__(self, path: str):
        self.path = path

    def _connect(self) -> socket.socket:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(ACK_TIMEOUT)
        sock.connect(self.path)
        return sock

    def ping(self) -> bool:
        with self._connect() as sock:
            sock.sendall(frame(PING, 0))
            kind, _, _ = read_frame(sock)
            return kind == PONG

    def _transfer(self, request_id: int, begin: dict, payload_parts, sha256: str) -> dict:
        with self._connect() as sock:
            sock.sendall(frame(BEGIN, request_id, json.dumps(begin, separators=(",", ":")).encode()))
            kind, _, body = read_frame(sock)
            if kind != ACK:
                raise WriterError("BEGIN rejected: " + body.decode(errors="replace"))
            for part in payload_parts:
                view = memoryview(part)
                for start in range(0, len(view), CHUNK):
                    sock.sendall(frame(DATA, request_id, view[start:start + CHUNK]))
            sock.sendall(frame(END, request_id, json.dumps({"sha256": sha256}).encode()))
            kind, _, body = read_frame(sock)
            if kind != ACK:
                raise WriterError("END rejected: " + body.decode(errors="replace"))
            return json.loads(body)

    def write_checkpoint(self, begin: dict, payload_parts, sha256: str) -> dict:
        """Stream one whole checkpoint; retried on timeouts and connection errors."""
        request_id = next(_request_ids) & 0xFFFFFFFF
        last = None
        for attempt in range(ATTEMPTS):
            try:
                return self._transfer(request_id, begin, payload_parts, sha256)
            except (OSError, socket.timeout) as error:
                last = error
                LOG.warning("ckptd transfer %d attempt %d failed: %s", request_id, attempt + 1, error)
                time.sleep(1.0 + attempt)
        raise WriterError(f"ckptd transfer failed after {ATTEMPTS} attempts: {last}")
