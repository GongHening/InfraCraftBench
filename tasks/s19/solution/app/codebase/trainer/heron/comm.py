# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Process-group setup and all communication between stages over Gloo.

Gloo reports the death of another stage as a RuntimeError of whatever call is
running. Every call goes through this module, which turns it into PeerLost.
"""
from __future__ import annotations

import contextlib
import datetime
import logging

import torch
import torch.distributed as dist

from .errors import PeerLost

LOG = logging.getLogger("heron.comm")

GLOO_TIMEOUT = datetime.timedelta(seconds=600)
HIDDEN = 256
EVAL_ROWS = 8


@contextlib.contextmanager
def _needs_peers():
    try:
        yield
    except RuntimeError as error:
        raise PeerLost(str(error)) from error


def init_group(cfg, port=None):
    url = "tcp://%s:%d" % (cfg.master_addr, cfg.master_port if port is None else port)
    LOG.info("joining %s as rank %d of %d", url, cfg.stage, cfg.stages)
    with _needs_peers():
        dist.init_process_group("gloo", init_method=url, rank=cfg.stage, world_size=cfg.stages,
                                timeout=GLOO_TIMEOUT)
    return dist.get_rank(), dist.get_world_size(), dist.get_backend()


def shutdown() -> None:
    if dist.is_initialized():
        dist.destroy_process_group()


def all_gather(tensor: torch.Tensor, stages: int) -> list:
    """The equally sized tensors of all stages in stage order."""
    peers = [torch.empty_like(tensor) for _ in range(stages)]
    with _needs_peers():
        dist.all_gather(peers, tensor)
    return peers


def broadcast(value):
    """The value of stage 0 on every stage."""
    box = [value]
    with _needs_peers():
        dist.broadcast_object_list(box, src=0)
    return box[0]


def gather(value, stage, stages):
    """The values of all stages in stage order on stage 0, None elsewhere."""
    values = [None] * stages if stage == 0 else None
    with _needs_peers():
        dist.gather_object(value, values, dst=0)
    return values


def barrier() -> None:
    with _needs_peers():
        dist.barrier()


class StageLink:
    """Post precisely one correctly sized receive for each operation."""

    def __init__(self, stage, stages, rows, seq_len):
        self.prev = stage - 1 if stage > 0 else None
        self.next = stage + 1 if stage < stages - 1 else None
        self.rows = rows
        self.seq_len = seq_len
        self._sends = []

    def _receive(self, peer: int, rows: int, seq_len: int) -> torch.Tensor:
        buffer = torch.empty((rows, seq_len, HIDDEN), dtype=torch.float32)
        with _needs_peers():
            dist.recv(buffer, src=peer)
        return buffer

    def _isend(self, tensor: torch.Tensor, peer: int) -> None:
        payload = tensor.detach().contiguous()
        with _needs_peers():
            self._sends.append((payload, dist.isend(payload, dst=peer)))

    def recv_activation(self, microbatch: int) -> torch.Tensor:
        return self._receive(self.prev, self.rows[microbatch], self.seq_len)

    def send_activation(self, tensor: torch.Tensor, microbatch: int) -> None:
        self._isend(tensor, self.next)

    def recv_gradient(self, microbatch: int) -> torch.Tensor:
        return self._receive(self.next, self.rows[microbatch], self.seq_len)

    def send_gradient(self, tensor: torch.Tensor, microbatch: int) -> None:
        self._isend(tensor, self.prev)

    def end_step(self) -> None:
        with _needs_peers():
            for _, work in self._sends:
                work.wait()
        self._sends.clear()

    def recv_eval(self, seq_len: int) -> torch.Tensor:
        return self._receive(self.prev, EVAL_ROWS, seq_len)

    def send_eval(self, tensor: torch.Tensor) -> None:
        with _needs_peers():
            dist.send(tensor.detach().contiguous(), dst=self.next)
