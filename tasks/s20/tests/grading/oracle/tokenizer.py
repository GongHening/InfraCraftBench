"""Evaluator reference for wren-tok-v2: greedy longest match over UTF-8 bytes."""
from __future__ import annotations

import hashlib
from pathlib import Path

SPECIALS = {"PAD": 0, "BOS": 1, "EOS": 2, "SEP": 3}
BYTE_BASE = 4
VOCAB_SIZE = 4096
MAX_PIECE = 32


class Vocab:
    def __init__(self, data: bytes):
        self.sha256 = hashlib.sha256(data).hexdigest()
        self.pieces: dict[bytes, int] = {}
        seen: set[int] = set()
        for number, line in enumerate(data.decode("utf-8").splitlines(), 1):
            if not line or line.startswith("#"):
                continue
            fields = line.split("\t")
            if len(fields) != 3:
                raise ValueError(f"vocab line {number}: expected id, kind, value")
            ident, kind, value = int(fields[0]), fields[1], fields[2]
            if ident in seen or not 0 <= ident < VOCAB_SIZE:
                raise ValueError(f"vocab line {number}: duplicate or out-of-range id")
            seen.add(ident)
            if kind == "special":
                if SPECIALS.get(value) != ident:
                    raise ValueError(f"vocab line {number}: special id mismatch")
            elif kind == "byte":
                if ident != BYTE_BASE + int(value, 16) or len(value) != 2:
                    raise ValueError(f"vocab line {number}: byte id mismatch")
            elif kind == "piece":
                piece = bytes.fromhex(value)
                if not 2 <= len(piece) <= MAX_PIECE or piece in self.pieces or ident < 260:
                    raise ValueError(f"vocab line {number}: invalid piece")
                self.pieces[piece] = ident
            else:
                raise ValueError(f"vocab line {number}: unknown kind {kind}")
        if seen != set(range(VOCAB_SIZE)):
            raise ValueError("vocabulary must define every id in [0, 4096)")
        self.trie: dict = {}
        for piece, ident in self.pieces.items():
            node = self.trie
            for byte in piece:
                node = node.setdefault(byte, {})
            node[-1] = ident

    @classmethod
    def load(cls, path: Path) -> "Vocab":
        return cls(path.read_bytes())

    def encode(self, data: bytes) -> list[int]:
        out: list[int] = []
        append = out.append
        trie = self.trie
        i, n = 0, len(data)
        while i < n:
            node = trie
            best, best_len = -1, 0
            j = i
            while j < n:
                node = node.get(data[j])
                if node is None:
                    break
                j += 1
                ident = node.get(-1)
                if ident is not None:
                    best, best_len = ident, j - i
            if best_len:
                append(best)
                i += best_len
            else:
                append(BYTE_BASE + data[i])
                i += 1
        return out
