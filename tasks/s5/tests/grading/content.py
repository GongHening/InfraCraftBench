"""Evaluator copy of the deterministic content generator of sdk.md section 3."""
from __future__ import annotations

import hashlib
import struct


def tw_gen(seed, size):
    """tw-gen-v1: SHA-256(seed || u64be(i)) blocks of 32 bytes, truncated to size."""
    prefix = seed.encode()
    blocks = (size + 31) // 32
    return b"".join(hashlib.sha256(prefix + struct.pack(">Q", i)).digest() for i in range(blocks))[:size]


def tw_gen_range(seed, offset, length):
    prefix = seed.encode()
    first = offset // 32
    last = (offset + length - 1) // 32 if length else first
    data = b"".join(hashlib.sha256(prefix + struct.pack(">Q", i)).digest() for i in range(first, last + 1))
    start = offset - first * 32
    return data[start:start + length]
