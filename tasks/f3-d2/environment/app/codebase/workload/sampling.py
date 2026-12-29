# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable canonical sampler; no numpy Generator implementation dependency."""
from __future__ import annotations
import hashlib
import struct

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


def dropout_seed(seed: int, step: int, microbatch: int) -> int:
    payload = b"dropout\0" + struct.pack("<QQQ", seed, step, microbatch)
    return int.from_bytes(hashlib.sha256(payload).digest()[:8], "little") & ((1 << 63) - 1)


def sample_digest(ids: list[int]) -> str:
    return hashlib.sha256(b"".join(struct.pack("<Q", i) for i in ids)).hexdigest()


class CanonicalLoader:
    """W=1 stream; cursor is a GLOBAL sample position, never a token offset."""
    def __init__(self, corpus, seed: int, micro_batch: int = 4):
        if micro_batch != 4:
            raise ValueError("F3-D2 micro batch is 4")
        self.corpus, self.seed, self.micro_batch = corpus, seed, micro_batch
        self.cursor = 0
        self._epoch, self._order = -1, []

    def next_batch(self):
        ids = []
        for _ in range(self.micro_batch):
            epoch, position = divmod(self.cursor, self.corpus.train_samples)
            if self._epoch != epoch:
                self._order = permutation(self.corpus.train_samples, (self.seed + epoch) & MASK64)
                self._epoch = epoch
            ids.append(self._order[position])
            self.cursor += 1
        x, y = self.corpus.batch(ids, split="train")
        return ids, x, y

    def state_dict(self):
        return {"seed": self.seed, "cursor": self.cursor, "micro_batch": 4,
                "train_samples": self.corpus.train_samples, "skip_ranges": [],
                "dataset_manifest_sha256": self.corpus.manifest_sha256}

    def load_state_dict(self, state):
        expected = self.state_dict()
        for key in expected:
            if key != "cursor" and state.get(key) != expected[key]:
                raise ValueError("incompatible loader state: " + key)
        if type(state.get("cursor")) is not int or state["cursor"] < 0:
            raise ValueError("invalid data cursor")
        self.cursor = state["cursor"]
        self._epoch, self._order = -1, []
