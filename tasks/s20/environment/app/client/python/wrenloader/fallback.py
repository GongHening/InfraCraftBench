# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Pure-Python tokenizer and packer used when no worker can serve a shard.

Keeps trainers running through a data-node outage. Slower than the Rust worker
(roughly 1 MB/s) but has no native dependencies.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import unicodedata

PAD, BOS, EOS, SEP = 0, 1, 2, 3
BYTE_BASE = 4
SAMPLE_TOKENS = 129
MIN_TAIL = 64
MAX_DOC_TOKENS = 2048


class Tokenizer:
    """Greedy longest-match tokenizer over the dataset vocabulary."""

    def __init__(self, vocab_path: Path, normalization: str, vocab_sha256: str = ""):
        self.normalization = normalization
        self.vocab_sha256 = vocab_sha256 or hashlib.sha256(Path(vocab_path).read_bytes()).hexdigest()
        self._trie: dict = {}
        for line in Path(vocab_path).read_text(encoding="utf-8").splitlines():
            if not line or line.startswith("#"):
                continue
            ident, kind, value = line.split("\t")
            if kind != "piece":
                continue
            piece = bytes.fromhex(value).decode("utf-8", errors="ignore")
            if not piece:
                continue
            node = self._trie
            for char in piece:
                node = node.setdefault(char, {})
            node[None] = int(ident)

    @classmethod
    def from_dataset(cls, root: str | Path) -> "Tokenizer":
        root = Path(root)
        manifest = json.loads((root / "dataset.json").read_text())
        section = manifest["tokenizer"]
        # Manifests written by the 1.x exporter name the normalization form here.
        form = section.get("normalizer", "NFKC")
        return cls(root / section["vocab"], form, section.get("vocab_sha256", ""))

    def normalize(self, raw: bytes) -> bytes:
        text = raw.decode("utf-8", errors="ignore")
        text = text.lstrip("﻿")
        text = "\n".join(text.splitlines())
        text = unicodedata.normalize(self.normalization, text)
        return text.encode("utf-8")

    def encode(self, raw: bytes) -> list[int]:
        text = self.normalize(raw).decode("utf-8")
        tokens: list[int] = []
        i = 0
        while i < len(text):
            node, best, best_len, j = self._trie, None, 0, i
            while j < len(text) and text[j] in node:
                node = node[text[j]]
                j += 1
                if None in node:
                    best, best_len = node[None], j - i
            if best is not None:
                tokens.append(best)
                i += best_len
            else:
                tokens.extend(BYTE_BASE + b for b in text[i].encode("utf-8"))
                i += 1
        return tokens


def pack_shard(tokenizer: Tokenizer, records: list[bytes], seen: set[bytes] | None = None) -> list[list[int]]:
    """Packs one shard's documents into 129-token samples (EOS after each document)."""
    seen = set() if seen is None else seen
    stream: list[int] = []
    for raw in records:
        if not tokenizer.normalize(raw):
            continue
        key = hashlib.sha1(raw).digest()
        if key in seen:
            continue
        seen.add(key)
        tokens = tokenizer.encode(raw)
        stream.extend(tokens[:MAX_DOC_TOKENS - 1] + [EOS])
    full = len(stream) // SAMPLE_TOKENS
    samples = [stream[k * SAMPLE_TOKENS:(k + 1) * SAMPLE_TOKENS] for k in range(full)]
    tail = len(stream) - full * SAMPLE_TOKENS
    if tail > MIN_TAIL:
        samples.append(stream[full * SAMPLE_TOKENS:] + [PAD] * (SAMPLE_TOKENS - tail))
    return samples
