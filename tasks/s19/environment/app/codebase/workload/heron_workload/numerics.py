# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Canonical loss weighting, loss accumulation and global gradient clipping."""
from __future__ import annotations

import struct

import torch

GLOBAL_BATCH = 32
MAX_NORM = 1.0
NORM_EPSILON = 1e-6
PARAMETER_COUNT = 53


def objective(loss: torch.Tensor, rows: int) -> torch.Tensor:
    """Scalar to backpropagate for a micro-batch of `rows` samples."""
    if type(rows) is not int or not 1 <= rows <= GLOBAL_BATCH:
        raise ValueError("invalid micro-batch row count")
    return loss * (rows / GLOBAL_BATCH)


def accumulate_loss(total, loss: torch.Tensor, rows: int) -> torch.Tensor:
    """Float32 step loss; call in ascending micro-batch order starting from None."""
    term = loss.detach().to(torch.float32) * (rows / GLOBAL_BATCH)
    return term if total is None else total + term


def parameter_norms(stage) -> torch.Tensor:
    """Float32 vector of per-parameter gradient L2 norms in the stage's global order."""
    norms = []
    for name, parameter in stage.named_parameters():
        if parameter.grad is None:
            raise ValueError("parameter without gradient: " + name)
        norms.append(torch.linalg.vector_norm(parameter.grad.detach(), 2.0))
    return torch.stack(norms).to(torch.float32)


def clip_coefficient(all_norms: torch.Tensor):
    """Global norm and clip coefficient from the 53 norms in global parameter order."""
    if all_norms.dtype != torch.float32 or tuple(all_norms.shape) != (PARAMETER_COUNT,):
        raise ValueError("expected 53 float32 per-parameter norms in global order")
    total = torch.linalg.vector_norm(all_norms, 2.0)
    coefficient = torch.clamp(MAX_NORM / (total + NORM_EPSILON), max=1.0)
    return total, coefficient


def apply_clip(stage, coefficient: torch.Tensor) -> None:
    for parameter in stage.parameters():
        parameter.grad.detach().mul_(coefficient)


def f32hex(value) -> str:
    if isinstance(value, torch.Tensor):
        value = value.detach().to(torch.float32).item()
    return struct.pack("<f", value).hex()


def f64hex(value: float) -> str:
    return struct.pack("<d", value).hex()
