# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Process-group setup and stage-to-stage transfers over Gloo."""
from __future__ import annotations

import datetime
import logging

import torch
import torch.distributed as dist

LOG = logging.getLogger("heron.comm")

# Long sequences can keep a stage waiting for its neighbour for a while; a
# generous timeout avoids tearing down healthy jobs during the pipeline fill.
GLOO_TIMEOUT = datetime.timedelta(minutes=30)
HIDDEN = 256
EVAL_ROWS = 8


def init_group(cfg):
    url = "tcp://%s:%d" % (cfg.master_addr, cfg.master_port)
    LOG.info("joining %s as rank %d of %d", url, cfg.stage, cfg.stages)
    dist.init_process_group("gloo", init_method=url, rank=cfg.stage, world_size=cfg.stages,
                            timeout=GLOO_TIMEOUT)
    return dist.get_rank(), dist.get_world_size(), dist.get_backend()


def shutdown() -> None:
    if dist.is_initialized():
        dist.destroy_process_group()


class _WaveReceiver:
    """Posts receives from one peer ahead of use, one wave at a time.

    Receives from a peer complete in posting order, so a wave of buffers lets
    Gloo land the next payloads while the stage still computes. `descending`
    is used for gradients, which arrive newest micro-batch first.
    """

    def __init__(self, peer: int, shape, wave: int, count: int, descending: bool):
        self._peer, self._shape, self._wave = peer, tuple(shape), wave
        self._count, self._descending = count, descending
        self._posted = {}

    def _index(self, position: int) -> int:
        return self._count - 1 - position if self._descending else position

    def _post_wave(self, wave: int) -> None:
        for k in range(self._wave):
            index = self._index(wave * self._wave + k)
            buffer = torch.empty(self._shape, dtype=torch.float32)
            self._posted[index] = (buffer, dist.irecv(buffer, src=self._peer))

    def get(self, index: int) -> torch.Tensor:
        if index not in self._posted:
            self._post_wave(self._index(index) // self._wave)
        buffer, work = self._posted.pop(index)
        work.wait()
        return buffer

    def reset(self) -> None:
        self._posted.clear()


class StageLink:
    """Activations flow to stage+1, activation gradients flow to stage-1."""

    def __init__(self, stage: int, stages: int, shape, micro_batches: int, wave: int | None = None):
        self.stage, self.stages = stage, stages
        self.prev = stage - 1 if stage > 0 else None
        self.next = stage + 1 if stage < stages - 1 else None
        self.shape = tuple(shape)
        wave = wave or stages
        self._activations = (_WaveReceiver(self.prev, shape, wave, micro_batches, descending=False)
                             if self.prev is not None else None)
        self._gradients = (_WaveReceiver(self.next, shape, wave, micro_batches, descending=True)
                           if self.next is not None else None)
        self._sends = []

    def _isend(self, tensor: torch.Tensor, peer: int) -> None:
        payload = tensor.detach().contiguous()
        self._sends.append((payload, dist.isend(payload, dst=peer)))

    def recv_activation(self, microbatch: int) -> torch.Tensor:
        return self._activations.get(microbatch)

    def send_activation(self, tensor: torch.Tensor, microbatch: int) -> None:
        self._isend(tensor, self.next)

    def recv_gradient(self, microbatch: int) -> torch.Tensor:
        return self._gradients.get(microbatch)

    def send_gradient(self, tensor: torch.Tensor, microbatch: int) -> None:
        self._isend(tensor, self.prev)

    def end_step(self) -> None:
        for _, work in self._sends:
            work.wait()
        self._sends.clear()
        for receiver in (self._activations, self._gradients):
            if receiver is not None:
                receiver.reset()

    def recv_eval(self, seq_len: int) -> torch.Tensor:
        buffer = torch.empty((EVAL_ROWS, seq_len, HIDDEN), dtype=torch.float32)
        dist.recv(buffer, src=self.prev)
        return buffer

    def send_eval(self, tensor: torch.Tensor) -> None:
        dist.send(tensor.detach().contiguous(), dst=self.next)
