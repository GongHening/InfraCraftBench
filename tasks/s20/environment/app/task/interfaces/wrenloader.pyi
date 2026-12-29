# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Public Python API of the participant-owned wrenloader package (normative signatures).
from typing import Any

import torch

STATE_FORMAT: str  # "wren-loader-state-v2"


class Loader:
    def next_batch(self) -> tuple[list[int], torch.Tensor, torch.Tensor]: ...
    def state_dict(self) -> dict[str, Any]: ...
    def load_state_dict(self, state: dict[str, Any]) -> None: ...  # ValueError on identity mismatch
    def close(self) -> None: ...


def open_loader(job: dict[str, Any], rank: int, world_size: int) -> Loader: ...


# wrenloader.fallback
class Tokenizer:
    vocab_sha256: str
    normalization: str  # "WNF-1"

    @classmethod
    def from_dataset(cls, root: str) -> "Tokenizer": ...
    def normalize(self, raw: bytes) -> bytes: ...
    def encode(self, raw: bytes) -> list[int]: ...
