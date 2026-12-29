# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable tiny GPT and its four-stage partition.

The evaluator's single-process reference builds exactly these Stage objects, so
parameter initialization, names, order and arithmetic are shared by both sides.
"""
from __future__ import annotations

import math

import torch
from torch import nn
from torch.nn import functional as F

VOCAB = 4096
WIDTH = 256
HEADS = 4
HEAD_WIDTH = 64
BLOCKS = 4
MAX_CONTEXT = 1024
MLP_WIDTH = 1024
DROPOUT = 0.1
STAGES = 4


class Attention(nn.Module):
    def __init__(self):
        super().__init__()
        self.qkv = nn.Linear(WIDTH, 3 * WIDTH)
        self.projection = nn.Linear(WIDTH, WIDTH)
        self.dropout = nn.Dropout(DROPOUT)
        mask = torch.tril(torch.ones(MAX_CONTEXT, MAX_CONTEXT, dtype=torch.bool))
        self.register_buffer("mask", mask, persistent=False)

    def forward(self, value):
        batch, length, width = value.shape
        q, k, v = self.qkv(value).chunk(3, dim=-1)
        q, k, v = [part.reshape(batch, length, HEADS, HEAD_WIDTH).transpose(1, 2) for part in (q, k, v)]
        scores = (q @ k.transpose(-2, -1)) * (1.0 / math.sqrt(HEAD_WIDTH))
        scores = scores.masked_fill(~self.mask[:length, :length], float("-inf"))
        mixed = self.dropout(F.softmax(scores, dim=-1)) @ v
        merged = mixed.transpose(1, 2).contiguous().reshape(batch, length, width)
        return self.dropout(self.projection(merged))


class Block(nn.Module):
    def __init__(self):
        super().__init__()
        self.norm1, self.norm2 = nn.LayerNorm(WIDTH), nn.LayerNorm(WIDTH)
        self.attention = Attention()
        self.mlp = nn.Sequential(nn.Linear(WIDTH, MLP_WIDTH), nn.GELU(), nn.Linear(MLP_WIDTH, WIDTH),
                                 nn.Dropout(DROPOUT))

    def forward(self, value):
        value = value + self.attention(self.norm1(value))
        return value + self.mlp(self.norm2(value))


class TinyGPT(nn.Module):
    def __init__(self):
        super().__init__()
        self.tokens = nn.Embedding(VOCAB, WIDTH)
        self.positions = nn.Embedding(MAX_CONTEXT, WIDTH)
        self.blocks = nn.Sequential(*(Block() for _ in range(BLOCKS)))
        self.norm = nn.LayerNorm(WIDTH)
        self.head = nn.Linear(WIDTH, VOCAB, bias=False)
        self.apply(self._initialize)

    @staticmethod
    def _initialize(module):
        if isinstance(module, (nn.Linear, nn.Embedding)):
            nn.init.normal_(module.weight, mean=0.0, std=0.02)
            if isinstance(module, nn.Linear) and module.bias is not None:
                nn.init.zeros_(module.bias)


class Stage(nn.Module):
    """One pipeline stage that keeps the global parameter names of TinyGPT."""

    def __init__(self, model: TinyGPT, index: int):
        super().__init__()
        if not 0 <= index < STAGES:
            raise ValueError("stage index out of range")
        self.index = index
        if index == 0:
            self.tokens = model.tokens
            self.positions = model.positions
        self.blocks = nn.ModuleDict({str(index): model.blocks[index]})
        if index == STAGES - 1:
            self.norm = model.norm
            self.head = model.head

    def forward(self, value, targets=None):
        if self.index == 0:
            if value.dtype != torch.long or value.dim() != 2 or value.shape[1] > MAX_CONTEXT:
                raise ValueError("stage 0 expects int64 token IDs [n, L]")
            position = torch.arange(value.shape[1], dtype=torch.long, device="cpu")
            value = self.tokens(value) + self.positions(position)
        value = self.blocks[str(self.index)](value)
        if self.index != STAGES - 1:
            return value
        if targets is None:
            raise ValueError("stage 3 needs targets")
        logits = self.head(self.norm(value))
        return F.cross_entropy(logits.reshape(-1, VOCAB), targets.reshape(-1))


def build_full(seed: int) -> TinyGPT:
    torch.manual_seed(seed)
    return TinyGPT()


def build_stage(seed: int, index: int) -> Stage:
    """Initialize the complete model from the job seed and keep one stage."""
    return Stage(build_full(seed), index)


def parameter_names(stage: Stage) -> list[str]:
    return [name for name, _ in stage.named_parameters()]


def components(stage: Stage, max_steps: int):
    optimizer = torch.optim.AdamW(stage.parameters(), lr=3e-4, betas=(0.9, 0.95), eps=1e-8,
                                  weight_decay=0.1, foreach=False, fused=False)
    scheduler = torch.optim.lr_scheduler.CosineAnnealingLR(optimizer, T_max=max_steps, eta_min=3e-5)
    return optimizer, scheduler


def eval_generator(seed: int) -> torch.Generator:
    return torch.Generator(device="cpu").manual_seed(seed ^ 0x5EED19)
