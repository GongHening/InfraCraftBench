# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable policy-gradient update (group-normalized advantages, clipped ratio).

One update consumes 4 groups x 8 samples. Samples are ordered by (position,
sample_index), shuffled with the stateful trainer RNG, and processed as four
minibatches of 8; each minibatch is one AdamW step with gradient clipping.
"""
from __future__ import annotations

import struct

import torch

import records

GROUPS_PER_UPDATE = 4
GROUP_SIZE = 8
BATCH = GROUPS_PER_UPDATE * GROUP_SIZE
MINIBATCH = 8
CLIP = 0.2
ADVANTAGE_EPS = 1.0e-6
LEARNING_RATE = 1.0e-5
WARMUP_STEPS = 16
MAX_GRAD_NORM = 1.0
RNG_SALT = 0x524C504F


def f32hex(value: float) -> str:
    return struct.pack("<f", value).hex()


def components(model):
    optimizer = torch.optim.AdamW(model.parameters(), lr=LEARNING_RATE, betas=(0.9, 0.95), eps=1e-8,
                                  weight_decay=0.0, foreach=False, fused=False)
    scheduler = torch.optim.lr_scheduler.LinearLR(optimizer, start_factor=0.1, end_factor=1.0, total_iters=WARMUP_STEPS)
    return optimizer, scheduler


def trainer_rng(seed: int):
    return torch.Generator(device="cpu").manual_seed((seed ^ RNG_SALT) & ((1 << 63) - 1))


def sample_loss(model, prompt, completion, behavior, advantage):
    sequence = list(prompt) + list(completion)
    logits = model.logits(torch.tensor([sequence[:-1]], dtype=torch.long))[0]
    logp = torch.log_softmax(logits, dim=-1)
    start = len(prompt) - 1
    targets = torch.tensor(list(completion), dtype=torch.long)
    current = logp[start:start + len(completion)].gather(1, targets.unsqueeze(1)).squeeze(1)
    ratio = torch.exp(current - torch.tensor(list(behavior), dtype=torch.float32))
    unclipped = ratio * advantage
    clipped = torch.clamp(ratio, 1.0 - CLIP, 1.0 + CLIP) * advantage
    return -torch.minimum(unclipped, clipped).mean()


def update(state, groups, prompt_set) -> dict:
    """Apply one update in place to state (records.parse_group dicts in any order)."""
    if len(groups) != GROUPS_PER_UPDATE:
        raise ValueError("an update consumes exactly 4 groups")
    ordered = sorted(groups, key=lambda group: group["position"])
    samples, rewards = [], []
    for group in ordered:
        prompt = prompt_set.tokens(group["prompt_id"])
        values = [records.f32_from_hex(sample["reward_f32_hex"]) for sample in group["samples"]]
        rewards.extend(values)
        tensor = torch.tensor(values, dtype=torch.float32)
        advantages = (tensor - tensor.mean()) / (tensor.std(correction=0) + ADVANTAGE_EPS)
        for index, sample in enumerate(group["samples"]):
            samples.append((prompt, records.decode_tokens(sample["completion_tokens_b64"]),
                            records.decode_f32(sample["logprobs_f32_b64"]), advantages[index].detach()))
    order = torch.randperm(BATCH, generator=state.rng).tolist()
    losses = []
    for first in range(0, BATCH, MINIBATCH):
        state.optimizer.zero_grad(set_to_none=True)
        accumulated = torch.zeros((), dtype=torch.float32)
        for index in order[first:first + MINIBATCH]:
            prompt, completion, behavior, advantage = samples[index]
            loss = sample_loss(state.model, prompt, completion, behavior, advantage)
            (loss / MINIBATCH).backward()
            accumulated = accumulated + loss.detach()
        torch.nn.utils.clip_grad_norm_(state.model.parameters(), MAX_GRAD_NORM, foreach=False)
        state.optimizer.step()
        state.scheduler.step()
        losses.append(f32hex((accumulated / MINIBATCH).item()))
    mean_reward = torch.tensor(rewards, dtype=torch.float32).mean().item()
    return {"loss_hex": losses, "mean_reward_hex": f32hex(mean_reward)}
