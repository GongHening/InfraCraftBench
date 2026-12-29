# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable RL policy: the F3 tiny GPT architecture without dropout (CPU float32).

Parameter names equal the F3 TinyGPT state dict, so an F3 checkpoint loads with
strict=True. There is no dropout and no other randomness in the forward pass.
"""
from __future__ import annotations

import math

import torch
from torch import nn
from torch.nn import functional as F

VOCAB = 4096
CONTEXT = 128
WIDTH = 256
LAYERS = 4
HEADS = 4
HEAD_DIM = WIDTH // HEADS


class Attention(nn.Module):
    def __init__(self):
        super().__init__()
        self.qkv = nn.Linear(WIDTH, 3 * WIDTH)
        self.projection = nn.Linear(WIDTH, WIDTH)
        self.register_buffer("mask", torch.tril(torch.ones(CONTEXT, CONTEXT, dtype=torch.bool)), persistent=False)

    def forward(self, value):
        batch, length, width = value.shape
        q, k, v = self.qkv(value).chunk(3, dim=-1)
        q, k, v = [part.reshape(batch, length, HEADS, HEAD_DIM).transpose(1, 2) for part in (q, k, v)]
        scores = (q @ k.transpose(-2, -1)) * (1.0 / math.sqrt(HEAD_DIM))
        scores = scores.masked_fill(~self.mask[:length, :length], float("-inf"))
        mixed = F.softmax(scores, dim=-1) @ v
        return self.projection(mixed.transpose(1, 2).contiguous().reshape(batch, length, width))


class Block(nn.Module):
    def __init__(self):
        super().__init__()
        self.norm1, self.norm2 = nn.LayerNorm(WIDTH), nn.LayerNorm(WIDTH)
        self.attention = Attention()
        self.mlp = nn.Sequential(nn.Linear(WIDTH, 4 * WIDTH), nn.GELU(), nn.Linear(4 * WIDTH, WIDTH))

    def forward(self, value):
        value = value + self.attention(self.norm1(value))
        return value + self.mlp(self.norm2(value))


class Policy(nn.Module):
    def __init__(self):
        super().__init__()
        self.tokens = nn.Embedding(VOCAB, WIDTH)
        self.positions = nn.Embedding(CONTEXT, WIDTH)
        self.blocks = nn.Sequential(*(Block() for _ in range(LAYERS)))
        self.norm = nn.LayerNorm(WIDTH)
        self.head = nn.Linear(WIDTH, VOCAB, bias=False)

    def logits(self, x):
        if x.dim() != 2 or x.shape[1] > CONTEXT:
            raise ValueError("input must be [batch, length<=128]")
        position = torch.arange(x.shape[1], dtype=torch.long, device="cpu")
        value = self.tokens(x) + self.positions(position)
        return self.head(self.norm(self.blocks(value)))


def load_initial(prompt_set) -> Policy:
    """Build the policy from the prompt set's `init_policy.safetensors` and verify its digest."""
    from safetensors.torch import load_file
    from state import tensor_digest
    model = Policy()
    tensors = load_file(str(prompt_set.root / "init_policy.safetensors"))
    if tensor_digest(tensors) != prompt_set.init_param_sha256:
        raise ValueError("initial policy digest differs from the prompt-set manifest")
    model.load_state_dict(tensors, strict=True)
    return model
