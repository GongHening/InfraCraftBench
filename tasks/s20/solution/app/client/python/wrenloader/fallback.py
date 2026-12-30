# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""WNF-1 and byte-piece tokenization using only the published vocabulary and table."""
import hashlib
import json
from functools import lru_cache
from pathlib import Path

PAD, EOS, SAMPLE_TOKENS, MIN_TAIL, MAX_DOC_TOKENS = 0, 2, 129, 64, 2048


@lru_cache(maxsize=1)
def normalization_table():
    classes, mappings, exclusions = {}, {}, set()
    table = Path(__file__).resolve().parents[3] / "task/interfaces/wnf1.tsv"
    for line in table.read_text().splitlines():
        if not line or line.startswith("#"):
            continue
        kind, cp, *fields = line.split("\t")
        char = chr(int(cp, 16))
        if kind == "C":
            classes[char] = int(fields[0])
        elif kind == "D":
            mappings[char] = tuple(chr(int(n, 16)) for n in fields)
        elif kind == "X":
            exclusions.add(char)
    pairs = {parts: c for c, parts in mappings.items() if len(parts) == 2 and c not in exclusions}

    def expand(c):
        return "".join(expand(p) for p in mappings[c]) if c in mappings else c

    return classes, {ord(c): expand(c) for c in mappings}, pairs


class Tokenizer:
    def __init__(self, path, normalization, digest):
        data = Path(path).read_bytes()
        if normalization != "WNF-1" or hashlib.sha256(data).hexdigest() != digest:
            raise ValueError("invalid vocabulary or normalization identity")
        self.vocab_sha256, self.normalization = digest, normalization
        self.classes, self.decomposition, self.pairs = normalization_table()
        self.trie = {}
        for line in data.decode().splitlines():
            if not line or line.startswith("#"):
                continue
            token, kind, value = line.split("\t")
            if kind == "piece":
                node = self.trie
                for byte in bytes.fromhex(value):
                    node = node.setdefault(byte, {})
                node[None] = int(token)

    @classmethod
    def from_dataset(cls, root):
        root = Path(root)
        spec = json.loads((root / "dataset.json").read_bytes())["tokenizer"]
        return cls(root / spec["vocab"], spec["normalization"], spec["vocab_sha256"])

    def normalize(self, raw):
        if raw.isascii():
            return raw.replace(b"\r\n", b"\n").replace(b"\r", b"\n")
        text = raw.decode("utf-8", errors="replace").removeprefix("\ufeff")
        text = text.replace("\r\n", "\n").replace("\r", "\n").translate(self.decomposition)
        ordered, marks = [], []
        for c in text:
            cc = self.classes.get(c, 0)
            if cc:
                marks.append((cc, c))
            else:
                if marks:
                    ordered.extend(ch for _, ch in sorted(marks, key=lambda x: x[0]))
                    marks.clear()
                ordered.append(c)
        ordered.extend(ch for _, ch in sorted(marks, key=lambda x: x[0]))
        result, starter, previous = [], None, 0
        for c in ordered:
            cc = self.classes.get(c, 0)
            if starter is not None and (previous == 0 or previous < cc):
                combined = self.pairs.get((result[starter], c))
                if combined is not None:
                    result[starter] = combined
                    continue
            if cc == 0:
                starter = len(result)
            previous = cc
            result.append(c)
        return "".join(result).encode()

    def encode_normalized(self, data, limit=None):
        tokens, i = [], 0
        while i < len(data) and (limit is None or len(tokens) < limit):
            token, end, j, node = data[i] + 4, i + 1, i, self.trie
            while j < len(data) and (node := node.get(data[j])) is not None:
                j += 1
                if None in node:
                    token, end = node[None], j
            tokens.append(token)
            i = end
        return tokens

    def encode(self, raw):
        return self.encode_normalized(self.normalize(raw))


def materialize(tokenizer, records, keepers):
    from array import array
    stream = array("H")
    for d in keepers:
        normalized = tokenizer.normalize(records[d])
        stream.extend(tokenizer.encode_normalized(normalized, MAX_DOC_TOKENS))
        stream.append(EOS)
    tail = len(stream) % SAMPLE_TOKENS
    if tail >= MIN_TAIL:
        stream.extend([PAD] * (SAMPLE_TOKENS - tail))
    elif tail:
        del stream[-tail:]
    return stream


def pack_shard(tokenizer, records, seen=None):
    seen = set() if seen is None else seen
    keepers = []
    for d, raw in enumerate(records):
        normalized = tokenizer.normalize(raw)
        digest = hashlib.sha256(normalized).digest()
        if normalized and digest not in seen:
            seen.add(digest)
            keepers.append(d)
    rows = materialize(tokenizer, records, keepers)
    return [rows[n:n + SAMPLE_TOKENS].tolist() for n in range(0, len(rows), SAMPLE_TOKENS)]
