# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Process-group setup and stage-to-stage transfers over Gloo."""
from __future__ import annotations

import datetime
import logging

import torch
import torch.distributed as dist

LOG = logging.getLogger("heron.comm")

GLOO_TIMEOUT = datetime.timedelta(seconds=600)
HIDDEN = 256
EVAL_ROWS = 8


def init_group(cfg, port=None):
    url = "tcp://%s:%d" % (cfg.master_addr, cfg.master_port if port is None else port)
    LOG.info("joining %s as rank %d of %d", url, cfg.stage, cfg.stages)
    dist.init_process_group("gloo", init_method=url, rank=cfg.stage, world_size=cfg.stages,
                            timeout=GLOO_TIMEOUT)
    return dist.get_rank(), dist.get_world_size(), dist.get_backend()


def shutdown() -> None:
    if dist.is_initialized():
        dist.destroy_process_group()


class StageLink:
    """Post precisely one correctly sized receive for each operation."""

    def __init__(self, stage, stages, rows, seq_len):
        self.prev = stage - 1 if stage > 0 else None
        self.next = stage + 1 if stage < stages - 1 else None
        self.rows = rows
        self.seq_len = seq_len
        self._sends = []

    def _receive(self, peer, microbatch):
        buffer = torch.empty((self.rows[microbatch], self.seq_len, HIDDEN), dtype=torch.float32)
        dist.recv(buffer, src=peer)
        return buffer

    def _isend(self, tensor: torch.Tensor, peer: int) -> None:
        payload = tensor.detach().contiguous()
        self._sends.append((payload, dist.isend(payload, dst=peer)))

    def recv_activation(self, microbatch: int) -> torch.Tensor:
        return self._receive(self.prev, microbatch)

    def send_activation(self, tensor: torch.Tensor, microbatch: int) -> None:
        self._isend(tensor, self.next)

    def recv_gradient(self, microbatch: int) -> torch.Tensor:
        return self._receive(self.next, microbatch)

    def send_gradient(self, tensor: torch.Tensor, microbatch: int) -> None:
        self._isend(tensor, self.prev)

    def end_step(self) -> None:
        for _, work in self._sends:
            work.wait()
        self._sends.clear()

    def recv_eval(self, seq_len: int) -> torch.Tensor:
        buffer = torch.empty((EVAL_ROWS, seq_len, HIDDEN), dtype=torch.float32)
        dist.recv(buffer, src=self.prev)
        return buffer

    def send_eval(self, tensor: torch.Tensor) -> None:
        dist.send(tensor.detach().contiguous(), dst=self.next)
