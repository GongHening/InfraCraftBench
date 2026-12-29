# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Executes one optimizer step of a stage according to the pipeline schedule."""
from __future__ import annotations

from dataclasses import dataclass
import logging
import os
import time

import torch
from torch.utils.checkpoint import checkpoint as recompute

from heron_workload.sampling import dropout_seed

from . import microbatch, schedule
from .config import GLOBAL_BATCH

LOG = logging.getLogger("heron.engine")

# Experimental: trade compute for memory on long sequences. Not exposed through
# the job API yet; operators enable it per node through the agent environment.
EXPERIMENTAL_RECOMPUTE = os.environ.get("HERON_EXPERIMENTAL_RECOMPUTE") == "1"


@dataclass
class StepResult:
    step: int
    loss: torch.Tensor | None
    grad_norm: torch.Tensor
    lr: float
    busy_s: float
    wall_s: float


class PipelineEngine:
    def __init__(self, cfg, module, optimizer, scheduler, link, audit, beacon, feed=None, corpus=None):
        self.cfg = cfg
        self.module = module
        self.optimizer = optimizer
        self.scheduler = scheduler
        self.link = link
        self.audit = audit
        self.beacon = beacon
        self.feed = feed
        self.corpus = corpus
        self.slices = microbatch.plan(GLOBAL_BATCH, cfg.spec.micro_batch_size)
        self.ops = schedule.build("gpipe", cfg.stages, cfg.stage, len(self.slices))
        LOG.info("stage %d schedule: %s", cfg.stage, schedule.describe(self.ops))

    # data -----------------------------------------------------------------
    def _batches(self, step: int):
        if not self.cfg.owns_data:
            return None
        start = step * GLOBAL_BATCH
        if self.feed.cursor != start:
            raise RuntimeError("data cursor %d does not match step %d" % (self.feed.cursor, step))
        batches = []
        for item in self.slices:
            ids = self.feed.ids(start + item.start, item.rows)
            x, y = self.corpus.batch(ids, "train", self.cfg.spec.seq_len)
            batches.append((ids, x, y))
        self.feed.cursor = start + GLOBAL_BATCH
        return batches

    # compute --------------------------------------------------------------
    def _run_module(self, inputs, targets):
        args = (inputs,) if targets is None else (inputs, targets)
        if EXPERIMENTAL_RECOMPUTE:
            return recompute(self.module, *args, use_reentrant=False, preserve_rng_state=False)
        return self.module(*args)

    def _forward(self, step, mb, batches, held):
        item = self.slices[mb]
        ids, x, y = batches[mb] if batches is not None else (None, None, None)
        self.audit.fwd_begin(step, mb, item.rows, ids)
        if self.cfg.is_first:
            inputs = x
        else:
            inputs = self.link.recv_activation(mb).requires_grad_()
        torch.manual_seed(dropout_seed(self.cfg.spec.seed, step, mb, self.cfg.stage))
        output = self._run_module(inputs, y if self.cfg.is_last else None)
        if not self.cfg.is_last:
            self.link.send_activation(output, mb)
        held[mb] = (inputs, output)
        self.audit.fwd_end(step, mb)

    def _backward(self, step, mb, held, losses):
        item = self.slices[mb]
        self.audit.bwd_begin(step, mb, item.rows, EXPERIMENTAL_RECOMPUTE)
        inputs, output = held.pop(mb)
        loss = None
        if self.cfg.is_last:
            loss = output
            (loss / len(self.slices)).backward()
            losses[mb] = loss.detach()
        else:
            gradient = self.link.recv_gradient(mb)
            torch.autograd.backward(output, grad_tensors=gradient)
        if not self.cfg.is_first:
            self.link.send_gradient(inputs.grad, mb)
        self.audit.bwd_end(step, mb, loss)

    def train_step(self, step: int) -> StepResult:
        started = time.monotonic()
        batches = self._batches(step)
        held, losses = {}, {}
        busy = 0.0
        for op in self.ops:
            began = time.monotonic()
            if op.kind == schedule.FORWARD:
                self._forward(step, op.microbatch, batches, held)
            else:
                self._backward(step, op.microbatch, held, losses)
            busy += time.monotonic() - began
        self.link.end_step()
        grad_norm = torch.nn.utils.clip_grad_norm_(self.module.parameters(), 1.0, foreach=False)
        lr = self.optimizer.param_groups[0]["lr"]
        self.optimizer.step()
        self.scheduler.step()
        self.optimizer.zero_grad(set_to_none=True)
        loss = torch.stack([losses[j] for j in sorted(losses)]).mean() if losses else None
        sample_ids = [i for ids, _, _ in batches for i in ids] if batches is not None else None
        self.audit.step_end(step, self.module, grad_norm, lr, loss, sample_ids)
        self.beacon.mark_step(step)
        return StepResult(step, loss, grad_norm, lr, busy, time.monotonic() - started)
