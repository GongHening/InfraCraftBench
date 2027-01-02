# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The Engine API of engine.md: replicated parameters, and moments and reduced gradients only for the owned blocks."""
import torch
import torch.distributed as dist

from model import CONTEXT, MICRO_BATCH, SLOTS
from noise import SlotNoise
from optim_math import global_loss, group_active, group_lr
from osprey_format.layout import BLOCK, layout, ownership
from . import control
from .exchange import RangeExchange, RowExchange
from .snapshots import Snapshots


class Engine:
    def __init__(self, ctx, model, job):
        self.ctx, self.job = ctx, job
        self.rank, self.world = ctx.rank, ctx.world_size
        self.desc = layout(job["model"]["memory_log2_rows"])
        self.boundaries = [ownership(self.desc["num_blocks"], self.world, r)[0] * BLOCK for r in range(self.world)]
        self.boundaries.append(self.desc["n_pad"])
        self.first, self.end = self.boundaries[self.rank:self.rank + 2]

        self.parameters = dict(model.named_parameters())
        self.flat = self.flatten()
        owned = self.flat[self.first:self.end]
        self.avg, self.square, self.gradient = (torch.zeros_like(owned) for _ in range(3))
        self.counters = {"dense_step": 0, "memory_step": 0}

        self.slots = list(range(self.rank, SLOTS, self.world))
        self.noise = {slot: SlotNoise(ctx.seed, slot) for slot in self.slots}
        self.rng = torch.Generator().manual_seed(ctx.seed ^ 0x45A17E)
        self.losses = []

        table = next(e for e in self.desc["params"] if e["name"] == "memory.table.weight")
        self.memory_start = table["offset"]
        rows = RowExchange(self, table, capacity=MICRO_BATCH * CONTEXT)
        model.memory.table.register_forward_pre_hook(rows.remember)
        self.exchanges = {"dense": [RangeExchange(self, 0, self.memory_start)],
                          "memory": [rows, RangeExchange(self, self.memory_start + table["numel"], self.desc["n_pad"])]}
        self.posted = []

        self.snapshots = Snapshots(self)
        self.unsaved = None         # the last step, if this attempt completed it and no checkpoint holds it
        self.stopping = False

    @torch.no_grad()
    def flatten(self):
        """Move the parameters into one canonical vector. The model keeps using them through views."""
        flat = torch.zeros(self.desc["n_pad"], dtype=torch.float32)
        for entry in self.desc["params"]:
            parameter = self.parameters[entry["name"]]
            view = flat.narrow(0, entry["offset"], entry["numel"]).view(entry["shape"])
            parameter.data = view.copy_(parameter)
        return flat

    def restore(self):
        return self.snapshots.restore() + 1

    def local_slots(self, step):
        return list(self.slots)

    def slot_noise(self, slot):
        return self.noise[slot]

    def eval_generator(self):
        return self.rng

    def active(self, group, step):
        return group_active(group, step, self.job["model"]["memory_warmup_steps"])

    def begin_slot(self, step, slot):
        """Nothing to do, end_slot leaves no gradient behind."""

    def end_slot(self, step, slot, loss):
        """Send the gradient of this slot. One round is in flight at a time, so finish the previous one first."""
        self.losses.append(loss)
        self.finish_round()
        for group, exchanges in self.exchanges.items():
            if self.active(group, step):
                for exchange in exchanges:
                    exchange.post(first=slot == self.slots[0])
                    self.posted.append(exchange)
        for parameter in self.parameters.values():
            parameter.grad = None

    def finish_round(self):
        for exchange in self.posted:
            exchange.fold()
        self.posted.clear()

    def step(self, step, update):
        self.finish_round()
        for group in self.desc["groups"]:
            if self.active(group, step):
                self.update(group, step, update)
        self.synchronize_parameters(self.desc["n_pad"] if self.active("memory", step) else self.memory_start)
        losses = self.gather_losses()
        self.unsaved = step
        return dict(loss_global=global_loss(losses), lr=group_lr("dense", step, self.job["max_steps"]))

    def update(self, group, step, update):
        counter = group + "_step"
        self.counters[counter] += 1
        lr = group_lr(group, step, self.job["max_steps"])
        blocks = self.desc["groups"][group]
        start = max(self.first, blocks["first_block"] * BLOCK)
        end = min(self.end, (blocks["first_block"] + blocks["block_count"]) * BLOCK)
        for at in range(start, end, BLOCK):
            own = slice(at - self.first, at - self.first + BLOCK)
            update(at // BLOCK, self.flat[at:at + BLOCK], self.gradient[own], self.avg[own], self.square[own],
                   group=group, lr=lr, step=self.counters[counter])

    def synchronize_parameters(self, end):
        """Every owner sends its blocks below end to all ranks."""
        shares = [(a, min(b, end)) for a, b in zip(self.boundaries, self.boundaries[1:])]
        works = [dist.broadcast(self.flat[a:b], source, async_op=True)
                 for source, (a, b) in enumerate(shares) if a < b]
        for work in works:
            work.wait()

    def gather_losses(self):
        """The losses of the step in slot order."""
        mine = torch.tensor(self.losses, dtype=torch.float64)
        self.losses.clear()
        by_rank = [torch.zeros_like(mine) for _ in range(self.world)]
        dist.all_gather(by_rank, mine)
        return torch.stack(by_rank, dim=1).flatten().tolist()

    def log(self, step, metrics):
        if self.rank == 0:
            control.report_step(self.ctx, step, metrics["loss_global"])

    def checkpoint(self, step):
        if (step + 1) % self.job["checkpoint"]["interval_steps"] == 0 or step + 1 == self.job["max_steps"]:
            self.snapshots.save(step)
            self.unsaved = None

    def should_stop(self):
        """The request reaches the nodes at different times, so the ranks agree on it."""
        flag = torch.tensor([control.stop_requested(self.ctx)], dtype=torch.int32)
        dist.all_reduce(flag, op=dist.ReduceOp.MAX)
        self.stopping = bool(flag.item())
        return self.stopping

    def finish(self):
        if self.stopping and self.unsaved is not None:
            self.snapshots.save(self.unsaved)
        self.snapshots.finish()
        # No rank leaves before rank 0 has committed the last save.
        dist.barrier()
        dist.destroy_process_group()
