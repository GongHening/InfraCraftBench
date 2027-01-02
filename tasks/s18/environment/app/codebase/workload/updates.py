# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Measure the actual operands of this rank's canonical AdamW calls.

Only block numbers, digests and byte counts leave the rank. A view of a
replicated allocation keeps its whole storage. Count a packed allocation
once even when it backs several sections. A streaming reducer can reuse
gradient scratch across calls.
"""
from __future__ import annotations

import hashlib
import operator
import struct

import torch
from optim_math import adamw_block


def _bytes(spans):
    """Size of a union of half-open address ranges."""
    size = end = 0
    for low, high in sorted(spans):
        size += max(0, high - max(low, end))
        end = max(high, end)
    return size


def _digest(tensor):
    return hashlib.sha256(memoryview(tensor.detach().numpy())).digest()


def run_step(engine, step):
    """Drive one update through a callback, independent of engine field names."""
    digests = []
    moments, gradients, backing = [], [], {}
    # Prevent allocator address reuse from looking like an alias. Storage
    # references hold no autograd graph and are released before checkpointing.
    retained = []

    def observe(tensor, spans, section):
        storage = tensor.untyped_storage()
        retained.append(storage)
        base, size = storage.data_ptr(), storage.nbytes()
        lo = tensor.data_ptr()
        hi = lo + tensor.numel() * tensor.element_size()
        if not base <= lo < hi <= base + size:
            raise ValueError("AdamW operand outside its storage")
        backing.setdefault((base, base + size), set()).add(section)
        spans.append((lo, hi))

    @torch.no_grad()
    def update(block, param, grad, exp_avg, exp_avg_sq, *, group, lr, step):
        if any(type(t) not in (torch.Tensor, torch.nn.Parameter) for t in (param, grad, exp_avg, exp_avg_sq)):
            raise TypeError("expected ordinary CPU tensors")
        if isinstance(block, bool) or isinstance(step, bool):
            raise TypeError("expected integer block number and group counter")
        # Normalize once, then measure exactly the scalars consumed by AdamW.
        block, step, lr = operator.index(block), operator.index(step), float(lr)
        group = str(group)
        controls = (group.encode("ascii") + b"\0", struct.pack("<d", lr), struct.pack("<Q", step))
        observe(grad, gradients, "gradient")
        observe(exp_avg, moments, "exp_avg")
        observe(exp_avg_sq, moments, "exp_avg_sq")
        inputs = (_digest(grad), _digest(param), _digest(exp_avg), _digest(exp_avg_sq))
        adamw_block(param, grad, exp_avg, exp_avg_sq, group=group, lr=lr, step=step)
        digests.append((block, *inputs, *controls, _digest(exp_avg), _digest(exp_avg_sq), _digest(param)))

    result = engine.step(step, update)
    digests.sort()
    sections = ("gradient", "params_in", "avg_in", "square_in", "group", "lr", "step",
                "exp_avg", "exp_avg_sq", "params")
    roots = {name: hashlib.sha256(b"".join(row[i] for row in digests)).hexdigest()
             for i, name in enumerate(sections, 1)}
    largest = max(((high - low + len(names) - 1) // len(names)
                   for (low, high), names in backing.items()), default=0)
    return result, dict(largest_section_bytes=largest, blocks=[row[0] for row in digests], sha256=roots,
                        moment_bytes=_bytes(moments), gradient_bytes=_bytes(gradients),
                        operand_bytes=_bytes(moments + gradients), storage_bytes=_bytes(backing))
