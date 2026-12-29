# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable S3 workload state: real resident bytes, unrelated to model compute.

Every rank holds the same 1536 MiB uint8 tensor. The logical checkpoint contains
one copy, divided into equal consecutive byte ranges among its four producers.
The byte at offset i is (i + 17 * seed) % 251. No RNG stream is consumed.
"""
import hashlib
import numpy as np
import torch

PAD_BYTES = 1536 * 1024 * 1024
CHUNK_BYTES = 1024 * 1024


def chunk(seed, offset, size):
    return ((np.arange(size, dtype=np.uint64) + offset + (17 * seed) % 251) % 251).astype(np.uint8)


def allocate(seed):
    value = torch.empty(PAD_BYTES, dtype=torch.uint8)
    target = value.numpy()
    for offset in range(0, PAD_BYTES, CHUNK_BYTES):
        target[offset:offset + CHUNK_BYTES] = chunk(seed, offset, min(CHUNK_BYTES, PAD_BYTES - offset))
    return value


def digest(value):
    if value.dtype != torch.uint8 or value.numel() != PAD_BYTES or not value.is_contiguous():
        raise ValueError("padding shape/dtype changed")
    return hashlib.sha256(memoryview(value.numpy())).hexdigest()
