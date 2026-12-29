# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Run the selected pipeline schedule with deterministic stage arithmetic."""
from __future__ import annotations

from dataclasses import dataclass
import time

import torch
import torch.distributed as dist

from heron_workload import numerics
from heron_workload.sampling import dropout_seed, microbatch_sizes
from . import schedule


@dataclass
class StepResult:
    step: int
    loss: torch.Tensor | None
    grad_norm: torch.Tensor
    lr: float
    busy_s: float
    wall_s: float


class PipelineEngine:
    def __init__(self, cfg, module, optimizer, scheduler, link, audit, beacon, feed=None):
        self.cfg, self.module = cfg, module
        self.optimizer, self.scheduler = optimizer, scheduler
        self.link, self.audit, self.beacon, self.feed = link, audit, beacon, feed
        self.rows = microbatch_sizes(cfg.spec.micro_batches)
        self.ops = schedule.build(cfg.spec.schedule, cfg.stages, cfg.stage, len(self.rows))
        self.previous_end = None

    def _compute(self, step, mb, inputs, targets):
        torch.manual_seed(dropout_seed(self.cfg.spec.seed, step, mb, self.cfg.stage))
        return self.module(inputs, targets) if self.cfg.is_last else self.module(inputs)

    def _forward(self, step, mb, batches, held):
        ids, inputs, targets = batches[mb] if batches is not None else (None, None, None)
        if not self.cfg.is_first:
            self.beacon.phase("recv", self.cfg.stage - 1)
            inputs = self.link.recv_activation(mb).requires_grad_()
            self.beacon.progress()
        started = time.monotonic()
        self.beacon.phase("compute")
        self.audit.fwd_begin(step, mb, self.rows[mb], ids)
        with torch.set_grad_enabled(not self.cfg.spec.activation_recompute):
            output = self._compute(step, mb, inputs, targets)
        self.audit.fwd_end(step, mb)
        elapsed = time.monotonic() - started
        self.beacon.progress()
        if not self.cfg.is_last:
            self.link.send_activation(output, mb)
        held[mb] = (inputs, targets, None if self.cfg.spec.activation_recompute else output)
        return elapsed

    def _backward(self, step, mb, held, losses):
        inputs, targets, output = held.pop(mb)
        gradient = None
        if not self.cfg.is_last:
            self.beacon.phase("recv", self.cfg.stage + 1)
            gradient = self.link.recv_gradient(mb)
            self.beacon.progress()
        started = time.monotonic()
        self.beacon.phase("compute")
        self.audit.bwd_begin(step, mb, self.rows[mb], self.cfg.spec.activation_recompute)
        if self.cfg.spec.activation_recompute:
            output = self._compute(step, mb, inputs, targets)
        if self.cfg.is_last:
            numerics.objective(output, self.rows[mb]).backward()
            losses[mb] = output.detach()
        else:
            output.backward(gradient)
        self.audit.bwd_end(step, mb, output if self.cfg.is_last else None)
        elapsed = time.monotonic() - started
        self.beacon.progress()
        if not self.cfg.is_first:
            self.link.send_gradient(inputs.grad, mb)
        return elapsed

    def _clip(self):
        # Gloo all_gather takes equally sized tensors. Strip the padding in the
        # canonical stage order before invoking the immutable clipping rule.
        widths = (14, 12, 12, 15)
        local = numerics.parameter_norms(self.module)
        padded = torch.zeros(max(widths), dtype=torch.float32)
        padded[:widths[self.cfg.stage]].copy_(local)
        peers = [torch.empty_like(padded) for _ in widths]
        dist.all_gather(peers, padded)
        all_norms = torch.cat([peer[:width] for peer, width in zip(peers, widths)])
        norm, coefficient = numerics.clip_coefficient(all_norms)
        numerics.apply_clip(self.module, coefficient)
        return norm

    def train_step(self, step, before_update=None):
        started = time.monotonic()
        batches = self.feed.step_batches(step, len(self.rows)) if self.feed is not None else None
        held, losses = {}, {}
        busy = 0.0
        for op in self.ops:
            if op.kind == schedule.FORWARD:
                busy += self._forward(step, op.microbatch, batches, held)
            else:
                busy += self._backward(step, op.microbatch, held, losses)
        self.link.end_step()
        self.beacon.phase("collective")
        norm = self._clip()
        if before_update is not None:
            before_update(step)
        lr = self.optimizer.param_groups[0]['lr']
        self.optimizer.step()
        self.scheduler.step()
        self.optimizer.zero_grad(set_to_none=True)
        loss = None
        for mb, value in sorted(losses.items()):
            loss = numerics.accumulate_loss(loss, value, self.rows[mb])
        ids = [sample for batch, _, _ in batches for sample in batch] if batches is not None else None
        self.audit.step_end(step, self.module, norm, lr, loss, ids)
        end = time.monotonic()
        elapsed = end - (self.previous_end if self.previous_end is not None else started)
        self.previous_end = end
        if before_update is None:
            self.beacon.mark_step(step)
        return StepResult(step, loss, norm, lr, busy, elapsed)
