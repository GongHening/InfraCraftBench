# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Replicated data-parallel engine (Osprey 0.9).

Slots are dealt round-robin (slot m runs on rank m % W). Gradients are views of
one flat bucket, so the local slots accumulate in place and a single Gloo
all-reduce produces the summed gradient on every rank. Every rank then runs the
same torch AdamW step over the full model.
"""
from __future__ import annotations

import logging

import torch
import torch.distributed as dist
from torch.optim.lr_scheduler import LambdaLR

from model import SLOTS, TOKENS_PER_STEP, parameter_group
from noise import SlotNoise
from optim_math import DENSE_PEAK, HYPER, MEMORY_LR, group_lr

from . import checkpoint, control
from .flat import FlatLayout

LOG = logging.getLogger("osprey.engine")


class ReplicatedEngine:
    def __init__(self, ctx, model, job: dict):
        if SLOTS % ctx.world_size:
            raise ValueError("world size must divide the slot count")
        self.ctx, self.model, self.job = ctx, model, job
        self.max_steps = job["max_steps"]
        self.interval = job["checkpoint"]["interval_steps"]
        self.local = [slot for slot in range(SLOTS) if slot % ctx.world_size == ctx.rank]
        self.layout = FlatLayout.from_module(model)
        # One bucket for every gradient; keeps the all-reduce a single Gloo call.
        self.bucket = torch.zeros(self.layout.total, dtype=torch.float32)
        for name, parameter in model.named_parameters():
            parameter.grad = self.layout.view(self.bucket, name)
        groups = {"dense": [], "memory": []}
        for name, parameter in model.named_parameters():
            groups[parameter_group(name)].append(parameter)
        self.optimizer = torch.optim.AdamW(
            [{"params": groups["dense"], "lr": DENSE_PEAK, **HYPER["dense"]},
             {"params": groups["memory"], "lr": MEMORY_LR, **HYPER["memory"]}],
            foreach=False, fused=False)
        max_steps = self.max_steps
        self.scheduler = LambdaLR(self.optimizer, [lambda step: group_lr("dense", step, max_steps) / DENSE_PEAK,
                                                   lambda step: 1.0])
        self.noise = {slot: SlotNoise(ctx.seed, slot) for slot in self.local}
        self.eval_rng = torch.Generator(device="cpu").manual_seed(ctx.seed ^ 0x45A17E)
        self.losses: dict[int, float] = {}
        self.tokens = 0
        self.last_save_ms = None
        LOG.info("replicated engine: rank %d slots %s bucket %d floats", ctx.rank, self.local,
                 self.layout.total)

    # -- workload callbacks -------------------------------------------------
    def restore(self) -> int:
        return checkpoint.restore(self)

    def local_slots(self, step: int) -> list[int]:
        return list(self.local)

    def slot_noise(self, slot: int) -> SlotNoise:
        return self.noise[slot]

    def eval_generator(self) -> torch.Generator:
        return self.eval_rng

    def begin_slot(self, step: int, slot: int) -> None:
        if slot == self.local[0]:
            self.bucket.zero_()

    def end_slot(self, step: int, slot: int, loss: float) -> None:
        self.losses[slot] = loss

    def step(self, step: int, update) -> dict:
        # The legacy optimizer still updates replicated state directly.
        dist.all_reduce(self.bucket, op=dist.ReduceOp.SUM)
        lr = self.optimizer.param_groups[0]["lr"]
        self.optimizer.step()
        self.scheduler.step()
        local = torch.tensor([sum(self.losses[slot] for slot in self.local) / len(self.local)],
                             dtype=torch.float32)
        gathered = [torch.empty_like(local) for _ in range(self.ctx.world_size)]
        dist.all_gather(gathered, local)
        self.losses.clear()
        self.tokens += TOKENS_PER_STEP
        return {"loss_global": torch.cat(gathered).mean().item(), "lr": lr}

    def log(self, step: int, metrics: dict) -> None:
        if self.ctx.rank == 0:
            extra = dict(metrics)
            if self.last_save_ms is not None:
                extra["ckpt_save_ms"] = self.last_save_ms
            control.push_metrics(self.ctx, step, extra, self.tokens)

    def checkpoint(self, step: int) -> None:
        if (step + 1) % self.interval == 0 or step + 1 == self.max_steps:
            checkpoint.save(self, step)

    def should_stop(self) -> bool:
        return control.stop_requested(self.ctx)

    def finish(self) -> None:
        dist.barrier()
        dist.destroy_process_group()
