# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable canonical sampler (PCG64 XSL-RR 128/64, Lemire bounded, Fisher-Yates).

Global step s consumes the 48 stream positions [48*s, 48*s+48). Logical slot m of
step s owns positions [48*s+4*m, 48*s+4*m+4), independent of world size or of the
rank that happens to compute the slot. Epoch e uses permutation(N, seed+e).
"""
from __future__ import annotations

import hashlib
import struct

from model import GLOBAL_BATCH, MICRO_BATCH, SLOTS

MASK64 = (1 << 64) - 1
MASK128 = (1 << 128) - 1
MULTIPLIER = 0x2360ED051FC65DA44385DF649FCCF645
INCREMENT = 0x5851F42D4C957F2D14057B7EF767814F


class PCG64:
    def __init__(self, seed: int):
        self.state = 0
        self._advance()
        self.state = (self.state + seed) & MASK128
        self._advance()

    def _advance(self):
        self.state = (self.state * MULTIPLIER + INCREMENT) & MASK128

    def raw(self) -> int:
        self._advance()
        value = ((self.state >> 64) ^ self.state) & MASK64
        rotation = self.state >> 122
        return ((value >> rotation) | (value << ((-rotation) & 63))) & MASK64

    def bounded(self, size: int) -> int:
        if not 1 <= size <= 1 << 64:
            raise ValueError("invalid bounded range")
        threshold = ((1 << 64) - size) % size
        while True:
            product = self.raw() * size
            if (product & MASK64) >= threshold:
                return product >> 64


def permutation(count: int, seed: int) -> list[int]:
    rng = PCG64(seed)
    result = list(range(count))
    for i in range(count - 1, 0, -1):
        j = rng.bounded(i + 1)
        result[i], result[j] = result[j], result[i]
    return result


def dropout_seed(seed: int, step: int, slot: int) -> int:
    payload = b"dropout\0" + struct.pack("<QQQ", seed, step, slot)
    return int.from_bytes(hashlib.sha256(payload).digest()[:8], "little") & ((1 << 63) - 1)


def sample_digest(ids) -> str:
    return hashlib.sha256(b"".join(struct.pack("<Q", i) for i in ids)).hexdigest()


class EpochPermutations:
    """Caches the two most recently used epoch permutations."""

    def __init__(self, train_samples: int, seed: int):
        if type(train_samples) is not int or train_samples < GLOBAL_BATCH:
            raise ValueError("training split too small")
        self.count, self.seed = train_samples, seed
        self._cache: dict[int, list[int]] = {}

    def sample(self, position: int) -> int:
        epoch, offset = divmod(position, self.count)
        order = self._cache.get(epoch)
        if order is None:
            order = permutation(self.count, (self.seed + epoch) & MASK64)
            self._cache = {key: value for key, value in self._cache.items() if key == epoch - 1}
            self._cache[epoch] = order
        return order[offset]


def slot_positions(step: int, slot: int) -> range:
    if type(step) is not int or step < 0 or type(slot) is not int or not 0 <= slot < SLOTS:
        raise ValueError("invalid step/slot")
    first = step * GLOBAL_BATCH + slot * MICRO_BATCH
    return range(first, first + MICRO_BATCH)


def slot_sample_ids(permutations: EpochPermutations, step: int, slot: int) -> list[int]:
    return [permutations.sample(position) for position in slot_positions(step, slot)]
