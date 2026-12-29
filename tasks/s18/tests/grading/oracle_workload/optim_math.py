# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable canonical optimizer math (osprey-optim-v2).

Only elementwise arithmetic lives here. Which rank owns a block, how gradients
are reduced and how state is checkpointed are platform responsibilities defined
in task/interfaces/workload.md and flat-layout.md. Every call operates on one
canonical block: four contiguous float32 tensors of exactly BLOCK_ELEMS values.
"""
from __future__ import annotations

import math

import torch

BLOCK_ELEMS = 65536
EVAL_INTERVAL = 20
GROUPS = ("dense", "memory")
HYPER = {
    "dense": {"betas": (0.9, 0.95), "eps": 1e-8, "weight_decay": 0.1},
    "memory": {"betas": (0.9, 0.98), "eps": 1e-8, "weight_decay": 0.0},
}
DENSE_PEAK, DENSE_FLOOR, DENSE_WARMUP = 3e-4, 3e-5, 10
MEMORY_LR = 1e-3


def group_lr(group: str, step: int, max_steps: int) -> float:
    if group == "memory":
        return MEMORY_LR
    if group != "dense" or type(step) is not int or step < 0 or type(max_steps) is not int or max_steps < 1:
        raise ValueError("invalid learning-rate query")
    if step < DENSE_WARMUP:
        return DENSE_PEAK * (step + 1) / DENSE_WARMUP
    progress = min(1.0, (step - DENSE_WARMUP) / max(1, max_steps - DENSE_WARMUP))
    return DENSE_FLOOR + 0.5 * (DENSE_PEAK - DENSE_FLOOR) * (1.0 + math.cos(math.pi * progress))


def group_active(group: str, step: int, memory_warmup_steps: int) -> bool:
    """Dense updates every step; the memory group only once its path is enabled."""
    if group == "dense":
        return True
    if group == "memory":
        return step >= memory_warmup_steps
    raise ValueError("unknown parameter group")


def _check_block(*tensors):
    for tensor in tensors:
        if (tensor.dtype != torch.float32 or tensor.device.type != "cpu" or not tensor.is_contiguous()
                or tensor.dim() != 1 or tensor.numel() != BLOCK_ELEMS):
            raise ValueError("canonical AdamW operates on one contiguous float32 block")


def adamw_block(param, grad, exp_avg, exp_avg_sq, *, group: str, lr: float, step: int) -> None:
    """Apply one canonical AdamW update to a block in place.

    ``step`` is the group's update count including this update (>= 1). Padding
    elements (param = grad = moments = +0.0) remain +0.0.
    """
    _check_block(param, grad, exp_avg, exp_avg_sq)
    if type(step) is not int or step < 1:
        raise ValueError("group step count must be a positive integer")
    hyper = HYPER[group]
    beta1, beta2 = hyper["betas"]
    if hyper["weight_decay"]:
        param.mul_(1.0 - lr * hyper["weight_decay"])
    exp_avg.mul_(beta1).add_(grad, alpha=1.0 - beta1)
    exp_avg_sq.mul_(beta2).addcmul_(grad, grad, value=1.0 - beta2)
    bias1 = 1.0 - beta1 ** step
    bias2 = 1.0 - beta2 ** step
    denom = exp_avg_sq.sqrt().div_(math.sqrt(bias2)).add_(hyper["eps"])
    param.addcdiv_(exp_avg, denom, value=-(lr / bias1))


def fold_gradients(blocks):
    """Reference fold-left of per-slot gradient blocks in slot order 0..11."""
    blocks = list(blocks)
    if not blocks:
        raise ValueError("no slot gradients")
    total = blocks[0].clone()
    for block in blocks[1:]:
        total.add_(block)
    return total


def global_loss(slot_losses) -> float:
    """Canonical job loss: float32 fold-left over slot order, then divide by the slot count."""
    values = list(slot_losses)
    if not values:
        raise ValueError("no slot losses")
    total = torch.tensor(values[0], dtype=torch.float32)
    for value in values[1:]:
        total = total + torch.tensor(value, dtype=torch.float32)
    return (total / len(values)).item()
