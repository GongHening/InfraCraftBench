# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable keyed CPU sampler.

One sequence at a time (batch size 1) with full-prefix recomputation at every
step, so the bits of a completion depend only on the weights, the prompt and the
sample key. The platform derives the sample key with `sample_key`; any other
derivation (per worker, per attempt, random) is a contract violation.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import struct

MAX_NEW_TOKENS = 32
EOS = 0
VOCAB = 4096
MIN_PROMPT_TOKENS = 8
MAX_PROMPT_TOKENS = 64
INT64_MAX = (1 << 63) - 1
UINT32_MAX = (1 << 32) - 1
KEY_DOMAIN = b"rlpost-sample-key-v1\x00"
STEP_DOMAIN = b"rlpost-sample-step-v1\x00"


def sample_key(seed: int, prompt_id: int, version: int, sample_index: int) -> int:
    """Normative key of one sample: first 8 SHA-256 bytes (little-endian) masked to 63 bits."""
    for value, high in ((seed, INT64_MAX), (prompt_id, UINT32_MAX), (version, INT64_MAX), (sample_index, UINT32_MAX)):
        if type(value) is not int or not 0 <= value <= high:
            raise ValueError("sample key component out of range")
    digest = hashlib.sha256(KEY_DOMAIN + struct.pack("<QIQI", seed, prompt_id, version, sample_index)).digest()
    return int.from_bytes(digest[:8], "little") & INT64_MAX


def uniform(key: int, step: int) -> float:
    if type(key) is not int or not 0 <= key <= INT64_MAX or type(step) is not int or not 0 <= step < MAX_NEW_TOKENS:
        raise ValueError("invalid sampler step key")
    digest = hashlib.sha256(STEP_DOMAIN + struct.pack("<QI", key, step)).digest()
    return (int.from_bytes(digest[:8], "little") >> 11) * (1.0 / 9007199254740992.0)


def choose(probabilities, u: float) -> int:
    """Inverse-CDF choice over float32 probabilities accumulated in index order as float64."""
    total = 0.0
    for p in probabilities:
        total += p
    target = u * total
    accumulated, last = 0.0, None
    for index, p in enumerate(probabilities):
        if p > 0.0:
            last = index
            accumulated += p
            if accumulated > target:
                return index
    if last is None:
        raise ValueError("degenerate distribution")
    return last


def work(prompt_length: int, completion_length: int) -> int:
    """Token positions processed: step t runs the model over prompt_length + t positions."""
    return completion_length * prompt_length + completion_length * (completion_length - 1) // 2


@dataclass(frozen=True)
class Completion:
    tokens: tuple
    logprobs: tuple
    finish_reason: str


def generate(model, prompt_tokens, key: int) -> Completion:
    import torch
    prompt = list(prompt_tokens)
    if not MIN_PROMPT_TOKENS <= len(prompt) <= MAX_PROMPT_TOKENS or any(
            type(t) is not int or not 0 < t < VOCAB for t in prompt):
        raise ValueError("invalid prompt")
    tokens, out, logprobs, finish = list(prompt), [], [], "length"
    with torch.no_grad():
        for step in range(MAX_NEW_TOKENS):
            logits = model.logits(torch.tensor([tokens], dtype=torch.long))[0, -1]
            logp = torch.log_softmax(logits.to(torch.float32), dim=-1)
            index = choose(torch.exp(logp).tolist(), uniform(key, step))
            out.append(index)
            logprobs.append(float(logp[index].item()))
            tokens.append(index)
            if index == EOS:
                finish = "eos"
                break
    return Completion(tuple(out), tuple(logprobs), finish)
