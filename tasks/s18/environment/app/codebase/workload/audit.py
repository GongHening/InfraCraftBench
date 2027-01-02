# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Evaluator audit client. Platform code must not open, import or patch this channel."""
from __future__ import annotations

import json
import socket
import time

SOCKET_PATH = "/run/idd/audit.sock"


class Audit:
    def __init__(self, context, restored_step):
        self.context = context
        self.restored_step = restored_step
        self.sequence = 0
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.socket.connect(SOCKET_PATH)

    def emit(self, event: str, **payload):
        context = self.context
        message = {"protocol": "osprey-audit-v1", "seq": self.sequence, "event": event,
                   "job_id": context.job_id, "attempt_id": context.attempt_id,
                   "rank": context.rank, "world_size": context.world_size,
                   "restored_step": self.restored_step, **payload}
        data = json.dumps(message, separators=(",", ":"), allow_nan=False).encode() + b"\n"
        if len(data) > 65536:
            raise ValueError("audit record too large")
        self.socket.sendall(data)
        self.sequence += 1

    def stop_before(self) -> int:
        """The process_start reply. Zero means no scheduled stop boundary."""
        reply = self.socket.recv(1)
        if not reply:
            raise RuntimeError("missing process_start acknowledgement")
        return reply[0]

    def close(self):
        self.socket.close()


def poll_stop(engine, step, stop_before):
    """At a scheduled boundary, wait for a real, rank-consistent stop."""
    while not engine.should_stop():
        if not stop_before or step < stop_before:
            return False
        time.sleep(0.05)
    return True
