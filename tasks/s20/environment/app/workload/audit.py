# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Evaluator audit client (s20-audit-v1). Participant code must not import or patch this."""
from __future__ import annotations

import json
import socket

PATH = "/run/idd/audit.sock"


class Audit:
    def __init__(self, context, job_name: str):
        self.context, self.job_name = context, job_name
        self.sequence = 0
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.socket.connect(PATH)

    def emit(self, event: str, **payload):
        context = self.context
        message = {"protocol": "s20-audit-v1", "seq": self.sequence, "event": event,
                   "job": self.job_name, "attempt_id": context.attempt_id,
                   "rank": context.rank, "W": context.world_size, **payload}
        data = json.dumps(message, separators=(",", ":"), allow_nan=False).encode() + b"\n"
        if len(data) > 65536:
            raise ValueError("audit record too large")
        self.socket.sendall(data)
        self.sequence += 1

    def close(self):
        self.socket.close()
