# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""HTTP clients for wren-coord and wren-worker (v1 protocol)."""
from __future__ import annotations

import json
import struct
import time
import urllib.error
import urllib.parse
import urllib.request

SAMPLE_TOKENS = 129


class TransportError(Exception):
    """A request failed after all retries."""


def parse_v1_frames(data: bytes) -> list[tuple[int, list[int]]]:
    """Decode a WSB1 body: magic, u32 count, then (u64 sid, u16 n, n x u16)."""
    if len(data) < 8 or data[:4] != b"WSB1":
        raise ValueError("not a WSB1 frame")
    (count,) = struct.unpack_from("<I", data, 4)
    offset, samples = 8, []
    for _ in range(count):
        if offset + 10 > len(data):
            raise ValueError("truncated sample header")
        sid, n = struct.unpack_from("<QH", data, offset)
        offset += 10
        end = offset + 2 * n
        if end > len(data):
            raise ValueError("truncated sample body")
        samples.append((sid, list(struct.unpack_from(f"<{n}H", data, offset))))
        offset = end
    return samples


def _request(url: str, *, data: bytes | None = None, timeout: float) -> tuple[int, bytes]:
    request = urllib.request.Request(url, data=data, method="POST" if data is not None else "GET")
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


class WorkerClient:
    """One worker. `stream` pops samples; retries absorb short network hiccups."""

    def __init__(self, worker_id: str, base_url: str, timeout: float = 30.0, retries: int = 5):
        self.worker_id, self.base_url = worker_id, base_url.rstrip("/")
        self.timeout, self.retries = timeout, retries

    def stream(self, source: str, max_samples: int = 64) -> list[tuple[int, list[int]]]:
        query = urllib.parse.urlencode({"source": source, "max": max_samples})
        delay, last = 1.0, None
        for _ in range(self.retries):
            try:
                status, body = _request(f"{self.base_url}/v1/stream?{query}", timeout=self.timeout)
                if status == 200:
                    return parse_v1_frames(body)
                last = f"HTTP {status}: {body[:200]!r}"
            except (OSError, ValueError) as error:  # timeouts, resets, short frames
                last = repr(error)
            time.sleep(delay)
            delay = min(delay * 2, 16.0)
        raise TransportError(f"{self.worker_id}: {last}")

    def healthy(self) -> bool:
        try:
            return _request(f"{self.base_url}/healthz", timeout=2.0)[0] == 200
        except OSError:
            return False

    def tokenize(self, raw: bytes) -> dict:
        status, body = _request(f"{self.base_url}/v1/tokenize", data=raw, timeout=self.timeout)
        if status != 200:
            raise TransportError(f"{self.worker_id}: tokenize HTTP {status}")
        return json.loads(body)


class CoordinatorClient:
    def __init__(self, base_url: str, timeout: float = 10.0):
        self.base_url, self.timeout = base_url.rstrip("/"), timeout

    def _get(self, path: str) -> dict:
        status, body = _request(self.base_url + path, timeout=self.timeout)
        if status != 200:
            raise TransportError(f"coordinator {path}: HTTP {status}")
        return json.loads(body)

    def config(self) -> dict:
        return self._get("/v1/config")

    def workers(self) -> list[dict]:
        return self._get("/v1/workers")["workers"]

    def assignments(self) -> dict:
        return self._get("/v1/assignments")
