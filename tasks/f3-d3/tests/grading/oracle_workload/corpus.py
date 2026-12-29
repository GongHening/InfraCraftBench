# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Read-only BPE token corpus. Never generates substitute training data."""
from __future__ import annotations
import hashlib
import json
from pathlib import Path
import numpy as np
import torch


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


class Corpus:
    def __init__(self, root: str | Path, verify: bool = True):
        self.root = Path(root)
        self.manifest_sha256 = file_sha256(self.root / "manifest.json")
        manifest = json.loads((self.root / "manifest.json").read_text())
        if (manifest["format"], manifest["vocab_size"], manifest["sequence_length"]) != ("corpus-v1", 4096, 128):
            raise ValueError("unsupported corpus")
        self.arrays = {}
        for name in ("train", "eval"):
            path = self.root / (name + ".bin")
            count = manifest[name + "_tokens"]
            if type(count) is not int or count < 129 or path.stat().st_size != count * 2:
                raise ValueError("token count mismatch")
            self.arrays[name] = np.memmap(path, dtype="<u2", mode="r", shape=(count,))
        if verify:
            for name in ("train.bin", "eval.bin", "tokenizer.json"):
                if file_sha256(self.root / name) != manifest["files"][name]:
                    raise ValueError("corpus checksum mismatch: " + name)
        self.train_samples = len(self.arrays["train"]) // 129
        self.eval_samples = len(self.arrays["eval"]) // 129
        if self.eval_samples < 4096:
            raise ValueError("evaluation corpus is too small")

    def batch(self, ids: list[int], split: str):
        source = self.arrays[split]
        if any(type(i) is not int or not 0 <= i < len(source) // 129 for i in ids):
            raise ValueError("sample ID out of range")
        rows = np.stack([source[i * 129:(i + 1) * 129] for i in ids]).astype(np.int64)
        if rows.max() >= 4096:
            raise ValueError("invalid token ID")
        tokens = torch.from_numpy(rows)
        return tokens[:, :-1].contiguous(), tokens[:, 1:].contiguous()
