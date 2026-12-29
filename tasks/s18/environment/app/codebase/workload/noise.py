# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable per-logical-slot input corruption stream.

Slot m owns one PCG64 stream seeded from (seed, m). Each call to ``corrupt``
draws one raw 64-bit value per input token; a draw below 3% of 2**64 replaces
the token by ``bounded(4096)`` from the same stream. The stream state therefore
advances by a data-independent but variable amount per step and is part of the
job's checkpointed state. It belongs to the logical slot, not to a rank.
"""
from __future__ import annotations

import hashlib
import struct

import torch

from model import CONTEXT, MICRO_BATCH, SLOTS, VOCAB
from sampling import PCG64

FORMAT = "osprey-slot-noise-v1"
CORRUPT_THRESHOLD = ((1 << 64) * 3) // 100
HEX = set("0123456789abcdef")


def stream_seed(seed: int, slot: int) -> int:
    payload = b"slotnoise\0" + struct.pack("<QQ", seed, slot)
    return int.from_bytes(hashlib.sha256(payload).digest()[:16], "little")


class SlotNoise:
    def __init__(self, seed: int, slot: int):
        if type(slot) is not int or not 0 <= slot < SLOTS:
            raise ValueError("invalid logical slot")
        self.slot = slot
        self.rng = PCG64(stream_seed(seed, slot))

    def corrupt(self, x: torch.Tensor) -> torch.Tensor:
        if x.dtype != torch.long or tuple(x.shape) != (MICRO_BATCH, CONTEXT):
            raise ValueError("unexpected input batch")
        values = x.reshape(-1).tolist()
        for index in range(len(values)):
            if self.rng.raw() < CORRUPT_THRESHOLD:
                values[index] = self.rng.bounded(VOCAB)
        return torch.tensor(values, dtype=torch.long).reshape(MICRO_BATCH, CONTEXT)

    def state_dict(self) -> dict:
        return {"format": FORMAT, "slot": self.slot, "state": format(self.rng.state, "032x")}

    def load_state_dict(self, value: dict) -> None:
        if not isinstance(value, dict) or set(value) != {"format", "slot", "state"}:
            raise ValueError("invalid slot noise state")
        state = value["state"]
        if value["format"] != FORMAT or value["slot"] != self.slot:
            raise ValueError("slot noise state belongs to another slot/format")
        if not isinstance(state, str) or len(state) != 32 or not set(state) <= HEX:
            raise ValueError("slot noise state must be 32 lowercase hex digits")
        self.rng.state = int(state, 16)

    def digest(self) -> str:
        return hashlib.sha256(self.rng.state.to_bytes(16, "little")).hexdigest()
