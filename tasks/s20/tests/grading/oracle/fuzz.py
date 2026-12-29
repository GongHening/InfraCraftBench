"""Seeded tokenizer conformance inputs (evaluator-only; expected values come from wnf/tokenizer).

Inputs mix every WNF-1 rule with the Unicode features that commonly break a
second implementation: decomposed and misordered marks, out-of-table composites,
compatibility characters, alternate line separators, BOMs and ill-formed UTF-8.
"""
from __future__ import annotations

from oracle.order import PCG64

ASCII = ["the ", "data ", "loader ", "shard ", "epoch ", "Wren ", "x = 1;\n", "fn main() {}\n",
         "  ", "\t", "\n", "?", "!", "0123", "-->", "A", "z"]
TEXT = ["café", "café", "naïve", "naïve", "Ångström", "Ångström",
        "Ångström", "Ωhm", "Kelvin", "ậ", "ậ", "ậ",
        "ǯ", "ǯ", "ελληνικά", "ά", "ά", "ά", "ΐ", "Ё", "Ё",
        "й", "й", "q̣̇", "é́", "̈́", "ʹ", ";", "·"]
OUTSIDE = ["≠", "≮", "≯", "가", "각", "が",
           "パ", "क़", "क़", "가", "中文数据", "日本語", "😀", "👩‍💻",
           "e⃗́", "בּ"]
COMPAT = ["ﬁ", "Ａｂ", "x²", " ", "①", "　", "Ω", "½", "ẛ̣"]
BREAKS = ["\r\n", "\r", "\n", "\r\r\n", "\x0b", "\x0c", "\x1c", "\x1d", "\x1e", "\x85", " ", " "]
BAD = [b"\xff", b"\xc0\xaf", b"\xe0\x80\xaf", b"\xed\xa0\x80", b"\xf0\x80\x80", b"\xf4\x90\x80\x80",
       b"\xe2\x82", b"\xc3", b"\x80\xbf", b"\xf1\x80\x80\xe1\x80\xc2"]


def _pick(rng: PCG64, items):
    return items[rng.bounded(len(items))]


def generate(seed: int, count: int = 160) -> list[dict]:
    rng = PCG64(seed ^ 0x5EED_20)
    vectors = []
    for index in range(count):
        parts: list[bytes] = []
        if rng.bounded(5) == 0:
            parts.append("﻿".encode())
        for _ in range(1 + rng.bounded(12)):
            kind = rng.bounded(100)
            if kind < 30:
                parts.append(_pick(rng, ASCII).encode())
            elif kind < 55:
                parts.append(_pick(rng, TEXT).encode())
            elif kind < 67:
                parts.append(_pick(rng, OUTSIDE).encode())
            elif kind < 75:
                parts.append(_pick(rng, COMPAT).encode())
            elif kind < 85:
                parts.append(_pick(rng, BREAKS).encode())
            elif kind < 92:
                parts.append(_pick(rng, BAD))
            elif kind < 96:
                parts.append("﻿".encode())
            else:
                marks = "".join(chr(0x300 + rng.bounded(0x70)) for _ in range(1 + rng.bounded(4)))
                parts.append(("o" + marks).encode())
        vectors.append({"id": f"fuzz-{seed}-{index:04d}", "input": b"".join(parts)})
    return vectors
