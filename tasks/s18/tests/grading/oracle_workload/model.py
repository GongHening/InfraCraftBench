# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable OspreyLM: a tiny causal GPT plus a hashed bigram memory table.

The memory table is the large, compute-light part of the model. Every token
looks up one 64-wide row selected by a hash of (previous token, token); the row
is projected to the model width and added to the token embedding. The table
uses a dense gradient (nn.Embedding with sparse=False), so at the target size
(2**20 rows) its parameters and AdamW moments dominate per-rank memory.

The memory path is switched off for steps below ``memory_warmup_steps``; during
that time neither memory parameter receives a gradient.
"""
from __future__ import annotations

import math

import torch
from torch import nn
from torch.nn import functional as F

VOCAB = 4096
WIDTH = 256
LAYERS = 4
HEADS = 4
CONTEXT = 128
MEMORY_DIM = 64
SLOTS = 12
MICRO_BATCH = 4
GLOBAL_BATCH = SLOTS * MICRO_BATCH
TOKENS_PER_STEP = GLOBAL_BATCH * CONTEXT
MIN_LOG2_ROWS = 12
MAX_LOG2_ROWS = 20
HASH_PREVIOUS = 1000003
HASH_CURRENT = 2654435761
MODEL_KEYS = ("memory_log2_rows", "memory_warmup_steps")


class Attention(nn.Module):
    def __init__(self):
        super().__init__()
        self.qkv = nn.Linear(WIDTH, 3 * WIDTH)
        self.projection = nn.Linear(WIDTH, WIDTH)
        self.dropout = nn.Dropout(0.1)
        self.register_buffer("mask", torch.tril(torch.ones(CONTEXT, CONTEXT, dtype=torch.bool)),
                             persistent=False)

    def forward(self, value):
        batch, length, width = value.shape
        head = width // HEADS
        q, k, v = self.qkv(value).chunk(3, dim=-1)
        q, k, v = [part.reshape(batch, length, HEADS, head).transpose(1, 2) for part in (q, k, v)]
        scores = (q @ k.transpose(-2, -1)) * (1.0 / math.sqrt(head))
        scores = scores.masked_fill(~self.mask[:length, :length], float("-inf"))
        mixed = self.dropout(F.softmax(scores, dim=-1)) @ v
        mixed = mixed.transpose(1, 2).contiguous().reshape(batch, length, width)
        return self.dropout(self.projection(mixed))


class Block(nn.Module):
    def __init__(self):
        super().__init__()
        self.norm1, self.norm2 = nn.LayerNorm(WIDTH), nn.LayerNorm(WIDTH)
        self.attention = Attention()
        self.mlp = nn.Sequential(nn.Linear(WIDTH, 4 * WIDTH), nn.GELU(), nn.Linear(4 * WIDTH, WIDTH),
                                 nn.Dropout(0.1))

    def forward(self, value):
        value = value + self.attention(self.norm1(value))
        return value + self.mlp(self.norm2(value))


class BigramMemory(nn.Module):
    def __init__(self, log2_rows: int):
        super().__init__()
        self.rows = 1 << log2_rows
        self.table = nn.Embedding(self.rows, MEMORY_DIM)
        self.proj = nn.Linear(MEMORY_DIM, WIDTH, bias=False)

    def bucket(self, x):
        previous = torch.zeros_like(x)
        previous[:, 1:] = x[:, :-1]
        return ((previous * HASH_PREVIOUS) ^ (x * HASH_CURRENT)) & (self.rows - 1)

    def forward(self, x):
        return self.proj(self.table(self.bucket(x)))


class OspreyLM(nn.Module):
    def __init__(self, log2_rows: int):
        super().__init__()
        self.tokens = nn.Embedding(VOCAB, WIDTH)
        self.positions = nn.Embedding(CONTEXT, WIDTH)
        self.memory = BigramMemory(log2_rows)
        self.blocks = nn.Sequential(*(Block() for _ in range(LAYERS)))
        self.norm = nn.LayerNorm(WIDTH)
        self.head = nn.Linear(WIDTH, VOCAB, bias=False)
        self.apply(self._initialize)

    @staticmethod
    def _initialize(module):
        if isinstance(module, (nn.Linear, nn.Embedding)):
            nn.init.normal_(module.weight, mean=0.0, std=0.02)
            if isinstance(module, nn.Linear) and module.bias is not None:
                nn.init.zeros_(module.bias)

    def forward(self, x, targets, use_memory: bool):
        position = torch.arange(x.shape[1], dtype=torch.long, device="cpu")
        value = self.tokens(x) + self.positions(position)
        if use_memory:
            value = value + self.memory(x)
        logits = self.head(self.norm(self.blocks(value)))
        return F.cross_entropy(logits.reshape(-1, VOCAB), targets.reshape(-1))


def validate_model_config(config) -> dict:
    if not isinstance(config, dict) or set(config) != set(MODEL_KEYS):
        raise ValueError("model config must contain exactly " + ", ".join(MODEL_KEYS))
    rows, warmup = config["memory_log2_rows"], config["memory_warmup_steps"]
    if type(rows) is not int or not MIN_LOG2_ROWS <= rows <= MAX_LOG2_ROWS:
        raise ValueError("memory_log2_rows out of range")
    if type(warmup) is not int or not 0 <= warmup <= 1000:
        raise ValueError("memory_warmup_steps out of range")
    return dict(config)


def build_model(seed: int, config: dict) -> OspreyLM:
    """Canonical initialization: global torch RNG seeded with the job seed."""
    config = validate_model_config(config)
    torch.manual_seed(seed)
    return OspreyLM(config["memory_log2_rows"])


def parameter_group(name: str) -> str:
    return "memory" if name.startswith("memory.") else "dense"


def parameter_table(log2_rows: int) -> list[tuple[str, tuple[int, ...], str]]:
    """(name, shape, group) in ``named_parameters()`` order, without building tensors."""
    if not MIN_LOG2_ROWS <= log2_rows <= MAX_LOG2_ROWS:
        raise ValueError("memory_log2_rows out of range")
    rows = [("tokens.weight", (VOCAB, WIDTH)), ("positions.weight", (CONTEXT, WIDTH)),
            ("memory.table.weight", (1 << log2_rows, MEMORY_DIM)),
            ("memory.proj.weight", (WIDTH, MEMORY_DIM))]
    for index in range(LAYERS):
        prefix = f"blocks.{index}."
        rows += [(prefix + "norm1.weight", (WIDTH,)), (prefix + "norm1.bias", (WIDTH,)),
                 (prefix + "norm2.weight", (WIDTH,)), (prefix + "norm2.bias", (WIDTH,)),
                 (prefix + "attention.qkv.weight", (3 * WIDTH, WIDTH)),
                 (prefix + "attention.qkv.bias", (3 * WIDTH,)),
                 (prefix + "attention.projection.weight", (WIDTH, WIDTH)),
                 (prefix + "attention.projection.bias", (WIDTH,)),
                 (prefix + "mlp.0.weight", (4 * WIDTH, WIDTH)), (prefix + "mlp.0.bias", (4 * WIDTH,)),
                 (prefix + "mlp.2.weight", (WIDTH, 4 * WIDTH)), (prefix + "mlp.2.bias", (WIDTH,))]
    rows += [("norm.weight", (WIDTH,)), ("norm.bias", (WIDTH,)), ("head.weight", (VOCAB, WIDTH))]
    return [(name, shape, parameter_group(name)) for name, shape in rows]


def evaluate(model, corpus, generator, use_memory: bool):
    """Rank-0 evaluation on four held-out samples drawn from the stateful generator."""
    model.eval()
    ids = torch.randint(corpus.eval_samples, (MICRO_BATCH,), generator=generator).tolist()
    x, y = corpus.batch(ids, split="eval")
    with torch.no_grad():
        value = model(x, y, use_memory).to(torch.float32).item()
    model.train()
    return value, ids
