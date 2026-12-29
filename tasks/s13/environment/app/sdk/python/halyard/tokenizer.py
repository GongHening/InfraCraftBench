# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Pure-Python simtok v0 (task/interfaces/tokenizer.md), used for client-side token counts.

The billing service imports this module as well, so that what the SDK estimates and what billing
charges are computed the same way.
"""
import os
import threading

BOS, EOS, SYSTEM, USER, ASSISTANT, END = 1, 2, 4, 5, 6, 7
BYTE_BASE = 16
FIRST_MERGE = 272
VOCAB_SIZE = 32768
DEFAULT_MERGES = "/opt/infracraftbench/share/simtok-v0.merges"


def _class(byte):
    if 0x41 <= byte <= 0x5A or 0x61 <= byte <= 0x7A:
        return "A"
    if 0x30 <= byte <= 0x39:
        return "D"
    if byte >= 0x80:
        return "U"
    if byte <= 0x20 or byte == 0x7F:
        return "W"
    return "P"


def pretokenize(data):
    """Splits bytes into pre-tokens (tokenizer.md Section 3)."""
    pieces = []
    n, i = len(data), 0
    while i < n:
        start = run = i
        if data[i] == 0x20 and i + 1 < n and _class(data[i + 1]) != "W":
            run = i + 1
        kind = _class(data[run])
        if kind != "W":
            end = run + 1
            while end < n and _class(data[end]) == kind and not (kind == "D" and end - run >= 3):
                end += 1
        else:
            end = i
            while end < n and _class(data[end]) == "W":
                end += 1
            if end < n and end - i > 1 and data[end - 1] == 0x20:
                end -= 1
        for p in range(start, end, 64):
            pieces.append(data[p:min(p + 64, end)])
        i = end
    return pieces


class Tokenizer:
    def __init__(self, path=None):
        path = path or os.environ.get("HALYARD_SIMTOK_MERGES") or DEFAULT_MERGES
        with open(path, "rb") as handle:
            lines = handle.read().split(b"\n")
        if lines[:3] != [b"#simtok v0", b"vocab_size 32768", b"n_special 16"]:
            raise ValueError("not a simtok v0 merges file: " + path)
        self._ranks = {}
        self._bytes = [b""] * BYTE_BASE + [bytes([b]) for b in range(256)]
        for line in lines[3:]:
            if not line:
                continue
            left, right = (int(x) for x in line.split(b" "))
            self._ranks[(left, right)] = len(self._bytes) - FIRST_MERGE
            self._bytes.append(self._bytes[left] + self._bytes[right])
        if len(self._bytes) != VOCAB_SIZE:
            raise ValueError("merges file has %d tokens" % len(self._bytes))
        self._cache = {}
        self._lock = threading.Lock()

    def token_bytes(self, token):
        return self._bytes[token]

    def _bpe(self, piece):
        ids = [BYTE_BASE + b for b in piece]
        ranks = self._ranks
        while len(ids) > 1:
            best = None
            for pair in zip(ids, ids[1:]):
                rank = ranks.get(pair)
                if rank is not None and (best is None or rank < best):
                    best = rank
            if best is None:
                break
            merged, i = [], 0
            while i < len(ids):
                if i + 1 < len(ids) and ranks.get((ids[i], ids[i + 1])) == best:
                    merged.append(FIRST_MERGE + best)
                    i += 2
                else:
                    merged.append(ids[i])
                    i += 1
            ids = merged
        return ids

    def encode(self, text):
        if isinstance(text, str):
            text = "".join("�" if 0xD800 <= ord(c) <= 0xDFFF else c for c in text).encode("utf-8")
        out = []
        for piece in pretokenize(text):
            ids = self._cache.get(piece)
            if ids is None:
                ids = self._bpe(piece)
                with self._lock:
                    if len(self._cache) < 200000:
                        self._cache[piece] = ids
            out.extend(ids)
        return out

    def decode(self, ids):
        return b"".join(self._bytes[i] for i in ids if 0 <= i < VOCAB_SIZE)


_default = None
_default_lock = threading.Lock()


def load_default():
    global _default
    with _default_lock:
        if _default is None:
            _default = Tokenizer()
        return _default
