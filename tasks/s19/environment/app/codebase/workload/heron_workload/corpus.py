# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Read-only corpus-v1 access for any supported sequence length."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import numpy as np
import torch

SEQUENCE_LENGTHS = (128, 256, 512, 1024)


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


class Corpus:
    def __init__(self, root, verify: bool = True):
        self.root = Path(root)
        self.manifest_sha256 = file_sha256(self.root / "manifest.json")
        manifest = json.loads((self.root / "manifest.json").read_text())
        if (manifest.get("format"), manifest.get("vocab_size"), manifest.get("sequence_length")) != ("corpus-v1", 4096, 128):
            raise ValueError("unsupported corpus manifest")
        self.arrays = {}
        for name in ("train", "eval"):
            path = self.root / (name + ".bin")
            count = manifest[name + "_tokens"]
            if type(count) is not int or count < 1025 * 8 or path.stat().st_size != count * 2:
                raise ValueError("token count mismatch: " + name)
            self.arrays[name] = np.memmap(path, dtype="<u2", mode="r", shape=(count,))
        if verify:
            for name in ("train.bin", "eval.bin", "tokenizer.json"):
                if file_sha256(self.root / name) != manifest["files"][name]:
                    raise ValueError("corpus checksum mismatch: " + name)

    def samples(self, split: str, seq_len: int) -> int:
        if seq_len not in SEQUENCE_LENGTHS:
            raise ValueError("unsupported sequence length")
        return len(self.arrays[split]) // (seq_len + 1)

    def batch(self, ids: list[int], split: str, seq_len: int):
        limit = self.samples(split, seq_len)
        if not ids or any(type(i) is not int or not 0 <= i < limit for i in ids):
            raise ValueError("sample ID out of range")
        source = self.arrays[split]
        width = seq_len + 1
        rows = np.stack([source[i * width:(i + 1) * width] for i in ids]).astype(np.int64)
        if rows.max() >= 4096:
            raise ValueError("invalid token ID")
        tokens = torch.from_numpy(rows)
        return tokens[:, :-1].contiguous(), tokens[:, 1:].contiguous()
