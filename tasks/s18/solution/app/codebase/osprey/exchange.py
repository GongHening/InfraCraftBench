# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Slot-ordered reduction of the gradient onto the owners of its blocks.

In every round each rank contributes the gradient of one slot. post() hands a round to Gloo and fold() adds it up, so
the data travels while the next slot computes. The sources of a round are added in rank order, which is slot order.
The first round of a step replaces what the previous step left. All buffers are allocated once.
"""
import torch
import torch.distributed as dist


class RangeExchange:
    """A contiguous part of the flat gradient. Every rank sends each owner its share."""

    def __init__(self, engine, start, end):
        self.shares = [max(0, min(end, b) - max(start, a)) for a, b in zip(engine.boundaries, engine.boundaries[1:])]
        own = self.shares[engine.rank]
        self.sizes = [own] * engine.world
        self.outgoing = torch.zeros(end - start, dtype=torch.float32)       # the gaps between parameters stay zero
        self.incoming = torch.zeros(engine.world * own, dtype=torch.float32)
        at = max(start, engine.first) - engine.first
        self.target = engine.gradient[at:at + own]
        self.parameters = [(engine.parameters[e["name"]],
                            self.outgoing.narrow(0, e["offset"] - start, e["numel"]).view(e["shape"]))
                           for e in engine.desc["params"] if start <= e["offset"] < end]

    def post(self, first):
        self.first = first
        for parameter, part in self.parameters:
            part.copy_(parameter.grad)
        self.work = dist.all_to_all_single(self.incoming, self.outgoing, self.sizes, self.shares, async_op=True)

    def fold(self):
        self.work.wait()
        for source, contribution in enumerate(self.incoming.view(len(self.sizes), self.sizes[0])):
            if self.first and source == 0:
                self.target.copy_(contribution)
            else:
                self.target.add_(contribution)


class RowExchange:
    """The memory table. A slot touches few of its rows, so all ranks exchange those and an owner picks its own."""

    def __init__(self, engine, table, capacity):
        rows, width = table["shape"]
        self.parameter = engine.parameters[table["name"]]
        self.low = min(rows, max(0, engine.first - table["offset"]) // width)
        self.high = max(self.low, min(rows, (engine.end - table["offset"]) // width))
        at = max(0, table["offset"] - engine.first)
        self.target = engine.gradient[at:at + (self.high - self.low) * width].view(self.high - self.low, width)
        self.touched = None
        # One message has room for every token of a slot. Row -1 marks unused places.
        self.rows = torch.full((capacity,), -1, dtype=torch.int64)
        self.values = torch.zeros((capacity, width), dtype=torch.float32)
        self.all_rows = [torch.zeros_like(self.rows) for _ in range(engine.world)]
        self.all_values = [torch.zeros_like(self.values) for _ in range(engine.world)]

    def remember(self, module, inputs):
        """Runs before the lookup. The gradient of the table is zero outside these rows."""
        self.touched = torch.unique(inputs[0])

    def post(self, first):
        self.first = first
        count = len(self.touched)
        self.rows[:count] = self.touched
        self.rows[count:] = -1
        self.values[:count] = self.parameter.grad.index_select(0, self.touched)
        self.works = [dist.all_gather(self.all_rows, self.rows, async_op=True),
                      dist.all_gather(self.all_values, self.values, async_op=True)]

    def fold(self):
        for work in self.works:
            work.wait()
        if self.first:
            self.target.zero_()
        for rows, values in zip(self.all_rows, self.all_values):
            own = ((self.low <= rows) & (rows < self.high)).nonzero().squeeze(1)
            if len(own):
                self.target.index_add_(0, rows[own] - self.low, values[own])
