"""Evaluator reference for WNF-1 text normalization (tokenizer.md, wnf1.tsv).

Pure standard library. It deliberately never calls unicodedata: the frozen table
in this directory is the normative character database, so the result does not
depend on the evaluator interpreter's Unicode version.
"""
from __future__ import annotations

from pathlib import Path

HERE = Path(__file__).resolve().parent


class Table:
    """Parsed wnf1-table-v1 records: combining classes, mappings, exclusions."""

    def __init__(self, text: str):
        self.ccc: dict[int, int] = {}
        self.decomposition: dict[int, tuple[int, ...]] = {}
        self.excluded: set[int] = set()
        for number, line in enumerate(text.splitlines(), 1):
            if not line or line.startswith("#"):
                continue
            fields = line.split("\t")
            kind = fields[0]
            try:
                if kind == "C" and len(fields) == 3:
                    cp, value = int(fields[1], 16), int(fields[2])
                    if not 0 < value < 256 or cp in self.ccc:
                        raise ValueError("bad combining class")
                    self.ccc[cp] = value
                elif kind == "D" and len(fields) in (3, 4):
                    cp = int(fields[1], 16)
                    if cp in self.decomposition:
                        raise ValueError("duplicate mapping")
                    self.decomposition[cp] = tuple(int(x, 16) for x in fields[2:])
                elif kind == "X" and len(fields) == 2:
                    self.excluded.add(int(fields[1], 16))
                else:
                    raise ValueError("unknown record")
            except ValueError as error:
                raise ValueError(f"wnf1 table line {number}: {error}") from None
        if not self.excluded <= set(self.decomposition):
            raise ValueError("exclusion without mapping")
        self.pairs: dict[tuple[int, int], int] = {}
        for cp, parts in self.decomposition.items():
            if len(parts) == 2 and cp not in self.excluded:
                self.pairs[parts] = cp

    @classmethod
    def load(cls, path: Path | None = None) -> "Table":
        return cls((path or HERE / "wnf1.tsv").read_text(encoding="utf-8"))


def decode(raw: bytes) -> str:
    """UTF-8 decoding with U+FFFD substitution of maximal subparts (Unicode 3.9)."""
    return raw.decode("utf-8", "replace")


def _decompose(cp: int, table: Table, out: list[int]) -> None:
    parts = table.decomposition.get(cp)
    if parts is None:
        out.append(cp)
        return
    for part in parts:
        _decompose(part, table, out)


def canonical(code_points: list[int], table: Table) -> list[int]:
    """Decompose, canonically order, then compose using only table data."""
    ccc = table.ccc
    decomposed: list[int] = []
    for cp in code_points:
        _decompose(cp, table, decomposed)
    i, n = 0, len(decomposed)
    while i < n:
        if ccc.get(decomposed[i], 0) == 0:
            i += 1
            continue
        j = i
        while j < n and ccc.get(decomposed[j], 0) != 0:
            j += 1
        # Python's sort is stable: equal classes keep their relative order.
        decomposed[i:j] = sorted(decomposed[i:j], key=lambda c: ccc[c])
        i = j
    result: list[int] = []
    starter, last = -1, -1
    for cp in decomposed:
        cc = ccc.get(cp, 0)
        if starter >= 0 and not (last != -1 and (last == 0 or last >= cc)):
            composite = table.pairs.get((result[starter], cp))
            if composite is not None:
                result[starter] = composite
                continue
        if cc == 0:
            starter, last = len(result), -1
        else:
            last = cc
        result.append(cp)
    return result


def normalize_text(text: str, table: Table) -> str:
    if text.startswith("﻿"):
        text = text[1:]
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    return "".join(map(chr, canonical([ord(c) for c in text], table)))


def normalize(raw: bytes, table: Table) -> bytes:
    """Raw record bytes -> normalized UTF-8 bytes (the tokenizer input)."""
    return normalize_text(decode(raw), table).encode("utf-8")
