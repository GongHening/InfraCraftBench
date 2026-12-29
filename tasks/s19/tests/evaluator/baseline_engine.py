"""Evaluator 1F1B comparator kernel, using the immutable model and stage I/O."""
from types import SimpleNamespace
import time

import torch
import torch.distributed as dist
from heron_workload import numerics, sampling


def operations(rank, count):
    # At local tick t, the forward index is t and the backward index
    # lags by the number of downstream stages.
    lag = 3 - rank
    for tick in range(count + lag):
        if tick < count:
            yield True, tick
        back = tick - lag
        if back >= 0:
            yield False, back


class PipelineEngine:
    def __init__(self, cfg, module, optimizer, scheduler, link, audit, beacon, feed=None):
        self.cfg, self.module, self.optimizer, self.scheduler = cfg, module, optimizer, scheduler
        self.audit, self.beacon, self.feed = audit, beacon, feed
        self.rows = sampling.microbatch_sizes(cfg.spec.micro_batches)
        self.previous_end = None

    def train_step(self, step):
        start = time.monotonic()
        rank = self.cfg.stage
        batches = self.feed.step_batches(step, len(self.rows)) if self.feed is not None else None
        activations, sends, busy, loss = {}, [], 0.0, None

        def receive(index, source):
            value = torch.empty((self.rows[index], self.cfg.spec.seq_len, 256))
            self.beacon.phase("recv", source)
            dist.recv(value, src=source)
            self.beacon.progress()
            return value

        def send(value, destination):
            contiguous = value.detach().contiguous()
            sends.append((contiguous, dist.isend(contiguous, dst=destination)))

        for forward, index in operations(rank, len(self.rows)):
            if forward:
                ids, value, target = batches[index] if batches is not None else (None, None, None)
                if rank:
                    value = receive(index, rank - 1).requires_grad_()
                begin = time.monotonic()
                self.beacon.phase("compute")
                self.audit.fwd_begin(step, index, self.rows[index], ids)
                torch.manual_seed(sampling.dropout_seed(self.cfg.spec.seed, step, index, rank))
                output = self.module(value, target) if rank == 3 else self.module(value)
                self.audit.fwd_end(step, index)
                busy += time.monotonic() - begin
                activations[index] = value, output
                self.beacon.progress()
                if rank != 3:
                    send(output, rank + 1)
            else:
                value, output = activations.pop(index)
                grad = receive(index, rank + 1) if rank != 3 else None
                begin = time.monotonic()
                self.beacon.phase("compute")
                self.audit.bwd_begin(step, index, self.rows[index], False)
                if rank == 3:
                    numerics.objective(output, self.rows[index]).backward()
                    loss = numerics.accumulate_loss(loss, output.detach(), self.rows[index])
                else:
                    output.backward(grad)
                self.audit.bwd_end(step, index, output if rank == 3 else None)
                busy += time.monotonic() - begin
                self.beacon.progress()
                if rank:
                    send(value.grad, rank - 1)

        for _payload, request in sends:
            request.wait()
        self.beacon.phase("collective")
        widths = (14, 12, 12, 15)
        local = torch.nn.functional.pad(numerics.parameter_norms(self.module), (0, 15 - widths[rank]))
        contributions = [torch.empty_like(local) for _ in widths]
        dist.all_gather(contributions, local)
        norm, coefficient = numerics.clip_coefficient(torch.cat(
            [value.narrow(0, 0, count) for count, value in zip(widths, contributions)]))
        numerics.apply_clip(self.module, coefficient)
        lr = self.optimizer.param_groups[0]["lr"]
        self.optimizer.step()
        self.scheduler.step()
        self.optimizer.zero_grad(set_to_none=True)
        ids = [sample for batch, _, _ in batches for sample in batch] if batches is not None else None
        self.audit.step_end(step, self.module, norm, lr, loss, ids)
        end = time.monotonic()
        wall = end - (self.previous_end if self.previous_end is not None else start)
        self.previous_end = end
        self.beacon.mark_step(step)
        return SimpleNamespace(step=step, loss=loss, grad_norm=norm, lr=lr, busy_s=busy, wall_s=wall)
