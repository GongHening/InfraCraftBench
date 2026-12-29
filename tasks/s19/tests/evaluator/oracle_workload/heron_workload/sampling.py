# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Canonical sample order, micro-batch plan, dropout seeds and digests.

Pure Python except eval_ids; no numpy Generator implementation dependency.
"""
from __future__ import annotations

import hashlib
import struct

GLOBAL_BATCH = 32
EVAL_BATCH = 8
EVAL_INTERVAL = 40
STAGES = 4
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


def microbatch_sizes(micro_batches: int) -> list[int]:
    """Balanced plan: the first 32 mod M micro-batches carry one extra sample."""
    if type(micro_batches) is not int or not 1 <= micro_batches <= GLOBAL_BATCH:
        raise ValueError("micro_batches must be an integer in 1..32")
    base, extra = divmod(GLOBAL_BATCH, micro_batches)
    return [base + 1 if j < extra else base for j in range(micro_batches)]


def microbatch_offsets(micro_batches: int) -> list[int]:
    offsets, total = [], 0
    for size in microbatch_sizes(micro_batches):
        offsets.append(total)
        total += size
    return offsets


def dropout_seed(seed: int, step: int, microbatch: int, stage: int) -> int:
    payload = b"heron-dropout\0" + struct.pack("<QQQQ", seed, step, microbatch, stage)
    return int.from_bytes(hashlib.sha256(payload).digest()[:8], "little") & ((1 << 63) - 1)


def sample_digest(ids: list[int]) -> str:
    return hashlib.sha256(b"".join(struct.pack("<Q", i) for i in ids)).hexdigest()


def is_eval_step(step: int, max_steps: int) -> bool:
    return (step + 1) % EVAL_INTERVAL == 0 or step + 1 == max_steps


def is_checkpoint_step(step: int, max_steps: int, interval_steps: int) -> bool:
    return (step + 1) % interval_steps == 0 or step + 1 == max_steps


def eval_ids(generator, corpus, seq_len: int) -> list[int]:
    import torch
    return torch.randint(corpus.samples("eval", seq_len), (EVAL_BATCH,), generator=generator).tolist()


class CanonicalFeed:
    """Global position cursor over per-epoch permutations of the training split."""

    def __init__(self, corpus, seed: int, seq_len: int):
        self.corpus, self.seed, self.seq_len = corpus, seed, seq_len
        self.train_samples = corpus.samples("train", seq_len)
        self.cursor = 0
        self._epoch, self._order = -1, []

    def ids(self, start: int, count: int) -> list[int]:
        result = []
        for position in range(start, start + count):
            epoch, offset = divmod(position, self.train_samples)
            if epoch != self._epoch:
                self._order = permutation(self.train_samples, (self.seed + epoch) & MASK64)
                self._epoch = epoch
            result.append(self._order[offset])
        return result

    def step_batches(self, step: int, micro_batches: int):
        """Return [(ids, x, y)] for every micro-batch of step and advance the cursor."""
        if self.cursor != step * GLOBAL_BATCH:
            raise ValueError("feed cursor %d does not start step %d" % (self.cursor, step))
        batches, position = [], step * GLOBAL_BATCH
        for size in microbatch_sizes(micro_batches):
            ids = self.ids(position, size)
            x, y = self.corpus.batch(ids, "train", self.seq_len)
            batches.append((ids, x, y))
            position += size
        self.cursor = (step + 1) * GLOBAL_BATCH
        return batches

    def state_dict(self) -> dict:
        return {"cursor": self.cursor, "seed": self.seed, "seq_len": self.seq_len,
                "train_samples": self.train_samples,
                "dataset_manifest_sha256": self.corpus.manifest_sha256}

    def load_state_dict(self, state: dict) -> None:
        expected = self.state_dict()
        for key in expected:
            if key != "cursor" and state.get(key) != expected[key]:
                raise ValueError("incompatible feed state: " + key)
        cursor = state.get("cursor")
        if type(cursor) is not int or cursor < 0 or cursor % GLOBAL_BATCH:
            raise ValueError("invalid feed cursor")
        self.cursor = cursor
        self._epoch, self._order = -1, []
