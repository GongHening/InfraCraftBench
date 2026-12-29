# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Owner-only optimizer state and deterministic, slot-ordered gradient exchange."""
import torch
import torch.distributed as dist

from model import SLOTS, TOKENS_PER_STEP
from noise import SlotNoise
from optim_math import adamw_block, global_loss, group_active, group_lr
from osprey_format.layout import BLOCK, layout, ownership
from . import control
from .snapshots import Snapshots


class Engine:
    def __init__(self, ctx, model, job):
        self.ctx, self.model, self.job = ctx, model, job
        self.rank, self.world = ctx.rank, ctx.world_size
        self.desc = layout(job["model"]["memory_log2_rows"])
        self.blocks = self.desc["num_blocks"]
        self.boundaries = [r * self.blocks // self.world * BLOCK for r in range(self.world + 1)]
        self.first, self.end = self.boundaries[self.rank:self.rank + 2]
        self.params = torch.zeros(self.desc["n_pad"], dtype=torch.float32)
        self.model_params = dict(model.named_parameters())
        with torch.no_grad():
            for e in self.desc["params"]:
                p = self.model_params[e["name"]]
                if list(p.shape) != e["shape"]:
                    raise ValueError(f"{e['name']}: unexpected parameter shape")
                view = self.params.narrow(0, e["offset"], e["numel"]).view(p.shape)
                view.copy_(p)
                p.data = view
        owned = self.params[self.first:self.end]
        self.avg = torch.zeros_like(owned)
        self.square = torch.zeros_like(owned)
        self.gradient = torch.zeros_like(owned)
        self.counters = {"dense_step": 0, "memory_step": 0}
        self.slots = list(range(self.rank, SLOTS, self.world))
        self.noise = {s: SlotNoise(ctx.seed, s) for s in self.slots}
        self.rng = torch.Generator().manual_seed(ctx.seed ^ 0x45A17E)
        self.losses = []
        self.table = next(e for e in self.desc["params"] if e["name"] == "memory.table.weight")
        self.rows = None
        self.row_hook = model.memory.table.register_forward_pre_hook(self.remember_rows)
        self.snap = Snapshots(self)
        self.last = -1
        self.stopping = False

    def remember_rows(self, module, args):
        # Embedding.backward has nonzero rows only for the actual indices consumed by this forward.
        self.rows = torch.unique(args[0].detach())

    def local_slots(self, step):
        return list(self.slots)

    def slot_noise(self, slot):
        return self.noise[slot]

    def eval_generator(self):
        return self.rng

    def begin_slot(self, step, slot):
        self.rows = None
        if slot == self.slots[0]:
            self.gradient.zero_()
            self.losses.clear()
        for p in self.model_params.values():
            p.grad = None

    def exchange_dense(self, start, end, first_round):
        for lo in range(start, end, BLOCK * 8):
            hi = min(end, lo + BLOCK * 8)
            send = torch.zeros(hi - lo, dtype=torch.float32)
            for e in self.desc["params"]:
                a = max(lo, e["offset"])
                b = min(hi, e["offset"] + e["numel"])
                grad = self.model_params[e["name"]].grad
                if a < b and grad is not None:
                    send[a-lo:b-lo].copy_(grad.reshape(-1)[a-e["offset"]:b-e["offset"]])
            splits = [max(0, min(hi, b) - max(lo, a)) for a, b in zip(self.boundaries, self.boundaries[1:])]
            size = splits[self.rank]
            received = torch.empty(self.world * size, dtype=torch.float32)
            dist.all_to_all_single(received, send, [size] * self.world, splits)
            if size:
                dest = self.gradient.narrow(0, max(lo, self.first) - self.first, size)
                for source, contribution in enumerate(received.view(self.world, size)):
                    if first_round and source == 0:
                        dest.copy_(contribution)
                    else:
                        dest.add_(contribution)

    def exchange_rows(self):
        offset, width = self.table["offset"], self.table["shape"][1]
        grad = self.model_params[self.table["name"]].grad
        indices = self.rows
        if grad is None or indices is None:
            raise RuntimeError("active memory table has no gradient")
        wire = (indices.tolist(), grad.index_select(0, indices).numpy().tobytes())
        contributions = [None] * self.world
        dist.all_gather_object(contributions, wire)
        flat = self.gradient.view(-1, width)
        for rows, data in contributions:
            ids = torch.tensor(rows, dtype=torch.int64)
            starts = ids * width + offset
            positions = torch.where((self.first <= starts) & (starts < self.end))[0]
            if positions.numel():
                values = torch.frombuffer(bytearray(data), dtype=torch.float32).view(-1, width)
                local = (starts.index_select(0, positions) - self.first) // width
                flat.index_add_(0, local, values.index_select(0, positions))

    def end_slot(self, step, slot, loss):
        self.losses.append(loss)
        first_round = slot < self.world
        self.exchange_dense(0, self.table["offset"], first_round)
        if group_active("memory", step, self.job["model"]["memory_warmup_steps"]):
            self.exchange_rows()
            self.exchange_dense(self.table["offset"] + self.table["numel"], self.desc["n_pad"], first_round)
        for p in self.model_params.values():
            p.grad = None

    def synchronize_parameters(self, end=None):
        end = self.desc["n_pad"] if end is None else end
        for source in range(self.world):
            a, b = self.boundaries[source:source + 2]
            if a < end:
                dist.broadcast(self.params[a:min(b, end)], source)

    def step(self, step):
        warmup = self.job["model"]["memory_warmup_steps"]
        for group, desc in self.desc["groups"].items():
            if not group_active(group, step, warmup):
                continue
            counter = group + "_step"
            self.counters[counter] += 1
            lr = group_lr(group, step, self.job["max_steps"])
            start = max(self.first // BLOCK, desc["first_block"])
            end = min(self.end // BLOCK, desc["first_block"] + desc["block_count"])
            for index in range(start, end):
                a = index * BLOCK
                local = slice(a - self.first, a - self.first + BLOCK)
                adamw_block(self.params[a:a + BLOCK], self.gradient[local], self.avg[local], self.square[local],
                            group=group, lr=lr, step=self.counters[counter])
        self.synchronize_parameters(None if group_active("memory", step, warmup) else self.table["offset"])
        by_rank = [None] * self.world
        dist.all_gather_object(by_rank, self.losses)
        losses = [by_rank[s % self.world][s // self.world] for s in range(SLOTS)]
        self.last = step
        return dict(loss_global=global_loss(losses), lr=group_lr("dense", step, self.job["max_steps"]))

    def restore(self):
        self.last = self.snap.restore()
        return self.last + 1

    def log(self, step, metrics):
        if self.rank == 0:
            control.push_metrics(self.ctx, step, metrics, TOKENS_PER_STEP * (step + 1))

    def checkpoint(self, step):
        if (step + 1) % self.job["checkpoint"]["interval_steps"] == 0 or step + 1 == self.job["max_steps"]:
            self.snap.save(step)

    def should_stop(self):
        flag = torch.tensor([int(control.stop_requested(self.ctx))], dtype=torch.int32)
        dist.all_reduce(flag, op=dist.ReduceOp.MAX)
        self.stopping = bool(flag.item())
        return self.stopping

    def finish(self):
        if self.stopping and self.last >= 0 and self.last != self.snap.last:
            self.snap.save(self.last)
        self.snap.finish()
        self.row_hook.remove()
        dist.barrier()
        dist.destroy_process_group()
