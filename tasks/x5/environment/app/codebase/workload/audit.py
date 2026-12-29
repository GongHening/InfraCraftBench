# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Evaluator protocol client. Participant code must not import or patch this."""
from __future__ import annotations
import json
import socket


class Audit:
    def __init__(self, context):
        self.context = context
        self.sequence = 0
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.socket.connect("/run/idd/audit.sock")

    def emit(self, event: str, **payload):
        context = self.context
        message = {"protocol": "f3-audit-v1", "seq": self.sequence, "event": event,
                   "job_id": context.job_id, "attempt_id": context.attempt_id,
                   "rank": context.rank, "W": context.world_size,
                   "resumed_from_step": context.resumed_from_step,
                   "skip_ranges": context.skip_ranges, **payload}
        data = json.dumps(message, separators=(",", ":"), allow_nan=False).encode() + b"\n"
        if len(data) > 65536:
            raise ValueError("audit record too large")
        self.socket.sendall(data)
        self.sequence += 1

    def close(self):
        self.socket.close()
