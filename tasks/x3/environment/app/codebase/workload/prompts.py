# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable prompt-set reader and canonical prompt stream (pure Python).

The prompt stream maps an int64 stream position to a prompt id with one PCG64
Fisher-Yates permutation per epoch, the same generator family as the F3 loader.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import struct

FORMAT = "rlprompts-v1"
VOCAB = 4096
EOS = 0
MIN_PROMPT_TOKENS = 8
MAX_PROMPT_TOKENS = 64
INT64_MAX = (1 << 63) - 1
MASK64 = (1 << 64) - 1
MASK128 = (1 << 128) - 1
MULTIPLIER = 0x2360ED051FC65DA44385DF649FCCF645
INCREMENT = 0x5851F42D4C957F2D14057B7EF767814F
REQUIRED_FILES = ("prompts.bin", "index.bin", "rules.jsonl", "init_policy.safetensors")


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


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _strict_int(value, low, high, name):
    if type(value) is not int or not low <= value <= high:
        raise ValueError("invalid " + name)
    return value


class PromptSet:
    """Read-only `rlprompts-v1` directory: manifest, token stream, offsets and rules."""

    def __init__(self, root, verify: bool = True):
        self.root = Path(root)
        self.manifest_sha256 = file_sha256(self.root / "manifest.json")
        manifest = json.loads((self.root / "manifest.json").read_text(encoding="utf-8"))
        if (manifest.get("format"), manifest.get("vocab_size"), manifest.get("eos_token_id")) != (FORMAT, VOCAB, EOS):
            raise ValueError("unsupported prompt set")
        self.count = _strict_int(manifest.get("prompt_count"), 1, (1 << 32) - 1, "prompt_count")
        self.init_param_sha256 = manifest.get("init_param_sha256")
        if not isinstance(self.init_param_sha256, str) or len(self.init_param_sha256) != 64:
            raise ValueError("manifest lacks init_param_sha256")
        files = manifest.get("files")
        if not isinstance(files, dict) or set(files) != set(REQUIRED_FILES):
            raise ValueError("manifest file table differs from rlprompts-v1")
        if verify:
            for name in REQUIRED_FILES:
                if file_sha256(self.root / name) != files[name]:
                    raise ValueError("prompt set checksum mismatch: " + name)
        self.manifest = manifest
        raw_index = (self.root / "index.bin").read_bytes()
        if len(raw_index) != 8 * (self.count + 1):
            raise ValueError("index size mismatch")
        self._offsets = struct.unpack("<%dQ" % (self.count + 1), raw_index)
        self._tokens = (self.root / "prompts.bin").read_bytes()
        if self._offsets[0] != 0 or 2 * self._offsets[-1] != len(self._tokens):
            raise ValueError("token stream size mismatch")
        for i in range(self.count):
            length = self._offsets[i + 1] - self._offsets[i]
            if not MIN_PROMPT_TOKENS <= length <= MAX_PROMPT_TOKENS:
                raise ValueError("prompt length outside 8..64 tokens")
        self._rules = None

    def tokens(self, prompt_id: int) -> list[int]:
        _strict_int(prompt_id, 0, self.count - 1, "prompt_id")
        start, end = self._offsets[prompt_id], self._offsets[prompt_id + 1]
        values = list(struct.unpack("<%dH" % (end - start), self._tokens[2 * start:2 * end]))
        if any(value >= VOCAB or value == EOS for value in values):
            raise ValueError("invalid prompt token")
        return values

    def rules(self, prompt_id: int) -> list[dict]:
        _strict_int(prompt_id, 0, self.count - 1, "prompt_id")
        if self._rules is None:
            rows = []
            with (self.root / "rules.jsonl").open(encoding="utf-8") as stream:
                for line_number, line in enumerate(stream):
                    row = json.loads(line)
                    if row.get("prompt_id") != line_number or not isinstance(row.get("rules"), list):
                        raise ValueError("rules.jsonl must list prompt ids in order")
                    rows.append(row["rules"])
            if len(rows) != self.count:
                raise ValueError("rules.jsonl row count mismatch")
            self._rules = rows
        return self._rules[prompt_id]


class PromptStream:
    """Position p -> prompt id: epoch e = p // count uses permutation(count, seed + e)."""

    def __init__(self, seed: int, count: int):
        self.seed = _strict_int(seed, 0, INT64_MAX, "seed")
        self.count = _strict_int(count, 1, (1 << 32) - 1, "count")
        self._epoch, self._order = -1, []

    def prompt_at(self, position: int) -> int:
        _strict_int(position, 0, INT64_MAX, "position")
        epoch, offset = divmod(position, self.count)
        if epoch != self._epoch:
            self._order = permutation(self.count, (self.seed + epoch) & MASK64)
            self._epoch = epoch
        return self._order[offset]
