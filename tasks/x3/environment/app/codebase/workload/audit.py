# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Evaluator audit protocol client. Participant code must not import, patch or emulate it."""
from __future__ import annotations

import json
import socket

SOCKET_PATH = "/run/rlpost/audit.sock"
PROTOCOL = "rlpost-audit-v1"
MAX_RECORD = 65536


class Audit:
    def __init__(self, role: str, identity: dict):
        if role not in ("trainer", "rollout"):
            raise ValueError("unknown audit role")
        self.role, self.identity, self.sequence = role, dict(identity), 0
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.socket.connect(SOCKET_PATH)

    def emit(self, event: str, **payload):
        message = {"protocol": PROTOCOL, "seq": self.sequence, "role": self.role, "event": event,
                   **self.identity, **payload}
        data = json.dumps(message, separators=(",", ":"), allow_nan=False).encode() + b"\n"
        if len(data) > MAX_RECORD:
            raise ValueError("audit record too large")
        self.socket.sendall(data)
        self.sequence += 1

    def close(self):
        self.socket.close()
