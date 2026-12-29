# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Replica registry: engines announce themselves with heartbeats (engine/src/control.rs)."""
from __future__ import annotations

import threading
import time
from dataclasses import asdict, dataclass

BLOCK_TOKENS_DEFAULT = 16


@dataclass
class Replica:
    node: str
    address: str
    ready: bool = False
    running: int = 0
    waiting: int = 0
    free_blocks: int = 0
    block_tokens: int = BLOCK_TOKENS_DEFAULT
    kv_blocks_total: int = 0
    config_version: int = 0
    last_seen: float = 0.0
    first_seen: float = 0.0

    def as_dict(self, now: float, timeout: float) -> dict:
        doc = asdict(self)
        doc["ready"] = self.ready and now - self.last_seen <= timeout
        doc["age_s"] = round(now - self.last_seen, 3)
        del doc["last_seen"]
        del doc["first_seen"]
        return doc


class Registry:
    def __init__(self, expected: list[str], timeout_s: float = 3.0):
        self.expected = list(expected)
        self.timeout = timeout_s
        self._lock = threading.Lock()
        self._replicas: dict[str, Replica] = {}

    def heartbeat(self, doc: dict) -> Replica:
        node = str(doc.get("node", ""))
        address = str(doc.get("address", ""))
        if not node or not address:
            raise ValueError("heartbeat needs node and address")
        now = time.monotonic()
        with self._lock:
            replica = self._replicas.get(node)
            if replica is None:
                replica = Replica(node=node, address=address, first_seen=now)
                self._replicas[node] = replica
            replica.address = address
            replica.ready = bool(doc.get("ready", False))
            replica.running = int(doc.get("running", 0))
            replica.waiting = int(doc.get("waiting", 0))
            replica.free_blocks = int(doc.get("free_blocks", 0))
            replica.block_tokens = int(doc.get("block_tokens", BLOCK_TOKENS_DEFAULT))
            replica.kv_blocks_total = int(doc.get("kv_blocks_total", 0))
            replica.config_version = int(doc.get("config_version", 0))
            replica.last_seen = now
            return replica

    def listing(self) -> list[dict]:
        now = time.monotonic()
        with self._lock:
            replicas = sorted(self._replicas.values(), key=lambda r: r.node)
            return [r.as_dict(now, self.timeout) for r in replicas]

    def ready_nodes(self) -> list[str]:
        return [r["node"] for r in self.listing() if r["ready"]]

    def addresses(self) -> dict[str, str]:
        with self._lock:
            return {r.node: r.address for r in self._replicas.values()}

    def all_ready(self) -> bool:
        ready = set(self.ready_nodes())
        return bool(self.expected) and all(node in ready for node in self.expected)
