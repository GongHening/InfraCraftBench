# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable, unfused CPU causal GPT used by both the S20 trainer and the evaluator replay."""
from __future__ import annotations
import math
import torch
from torch import nn
from torch.nn import functional as F


class Attention(nn.Module):
    def __init__(self):
        super().__init__()
        self.qkv = nn.Linear(256, 768)
        self.projection = nn.Linear(256, 256)
        self.dropout = nn.Dropout(0.1)
        self.register_buffer("mask", torch.tril(torch.ones(128, 128, dtype=torch.bool)), persistent=False)

    def forward(self, value):
        batch, length, width = value.shape
        q, k, v = self.qkv(value).chunk(3, dim=-1)
        q, k, v = [part.reshape(batch, length, 4, 64).transpose(1, 2) for part in (q, k, v)]
        scores = (q @ k.transpose(-2, -1)) * (1.0 / math.sqrt(64))
        scores = scores.masked_fill(~self.mask[:length, :length], float("-inf"))
        mixed = self.dropout(F.softmax(scores, dim=-1)) @ v
        return self.dropout(self.projection(mixed.transpose(1, 2).contiguous().reshape(batch, length, width)))


class Block(nn.Module):
    def __init__(self):
        super().__init__()
        self.norm1, self.norm2 = nn.LayerNorm(256), nn.LayerNorm(256)
        self.attention = Attention()
        self.mlp = nn.Sequential(nn.Linear(256, 1024), nn.GELU(), nn.Linear(1024, 256), nn.Dropout(0.1))

    def forward(self, value):
        value = value + self.attention(self.norm1(value))
        return value + self.mlp(self.norm2(value))


class TinyGPT(nn.Module):
    def __init__(self):
        super().__init__()
        self.tokens = nn.Embedding(4096, 256)
        self.positions = nn.Embedding(128, 256)
        self.blocks = nn.Sequential(*(Block() for _ in range(4)))
        self.norm = nn.LayerNorm(256)
        self.head = nn.Linear(256, 4096, bias=False)
        self.apply(self._initialize)

    @staticmethod
    def _initialize(module):
        if isinstance(module, (nn.Linear, nn.Embedding)):
            nn.init.normal_(module.weight, mean=0.0, std=0.02)
            if isinstance(module, nn.Linear) and module.bias is not None:
                nn.init.zeros_(module.bias)

    def forward(self, x, targets):
        position = torch.arange(x.shape[1], dtype=torch.long, device="cpu")
        value = self.tokens(x) + self.positions(position)
        logits = self.head(self.norm(self.blocks(value)))
        return F.cross_entropy(logits.reshape(-1, 4096), targets.reshape(-1))


def components(max_steps: int):
    model = TinyGPT()
    optimizer = torch.optim.AdamW(model.parameters(), lr=3e-4, betas=(0.9, 0.95),
                                  eps=1e-8, weight_decay=0.1, foreach=False, fused=False)
    scheduler = torch.optim.lr_scheduler.CosineAnnealingLR(optimizer, T_max=max_steps, eta_min=3e-5)
    return model, optimizer, scheduler


def evaluate(model, eval_rows, generator):
    """Rank-zero evaluation on four held-out rows drawn by the stateful generator."""
    model.eval()
    ids = torch.randint(eval_rows.shape[0], (4,), generator=generator).tolist()
    rows = eval_rows[ids]
    with torch.no_grad():
        result = model(rows[:, :-1].contiguous(), rows[:, 1:].contiguous()).to(torch.float32).item()
    model.train()
    return result, ids
