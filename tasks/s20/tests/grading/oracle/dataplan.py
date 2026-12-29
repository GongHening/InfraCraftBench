"""Evaluator reference for global deduplication, packing and the plan identity.

Implements spec sections "Deduplication", "Packing" and "Plan identity" from the
public contract (task/spec.md, task/interfaces/plan.md) without consulting any
participant output. Everything is a pure function of the frozen dataset.
"""
from __future__ import annotations

from bisect import bisect_right
import hashlib
import json
from pathlib import Path
import struct

from oracle import wnf
from oracle.shards import Dataset, canonical_json
from oracle.tokenizer import Vocab, SPECIALS

SAMPLE = 129
MAX_DOC = 2048
MIN_TAIL = 64
EOS, PAD = SPECIALS["EOS"], SPECIALS["PAD"]


def sid(source: int, shard: int, index: int) -> int:
    if not (0 <= source < 256 and 0 <= shard < 1 << 24 and 0 <= index < 1 << 24):
        raise ValueError("sample identity component out of range")
    return (source << 48) | (shard << 24) | index


def split_sid(value: int) -> tuple[int, int, int]:
    if type(value) is not int or value < 0 or value >> 56:
        raise ValueError("invalid sample id")
    return value >> 48, (value >> 24) & 0xFFFFFF, value & 0xFFFFFF


class Shard:
    __slots__ = ("source", "index", "name", "documents", "keepers", "duplicates", "empty",
                 "samples", "doc_starts", "doc_records", "doc_hashes", "padding")

    def summary(self) -> dict:
        digest = hashlib.sha256(b"".join(struct.pack("<I", d) for d in self.keepers)).hexdigest()
        return {"name": self.name, "documents": self.documents, "keepers": len(self.keepers),
                "duplicates": self.duplicates, "empty": self.empty,
                "samples": len(self.samples), "keeper_digest": digest}

    def spans(self, k: int) -> dict:
        """Document pieces of packed sample k: (record, offset, count) plus padding."""
        start, end = k * SAMPLE, (k + 1) * SAMPLE
        result = []
        position = start
        limit = end - (self.padding if k == len(self.samples) - 1 else 0)
        while position < limit:
            doc = bisect_right(self.doc_starts, position) - 1
            doc_end = self.doc_starts[doc + 1]
            count = min(doc_end, limit) - position
            result.append({"record": self.doc_records[doc], "token_offset": position - self.doc_starts[doc],
                           "token_count": count, "doc_sha256": self.doc_hashes[doc]})
            position += count
        padding = self.padding if k == len(self.samples) - 1 else 0
        return {"spans": result, "padding": padding}


class Plan:
    """Complete reference plan: keepers, packed samples and canonical identity."""

    def __init__(self, dataset: Dataset, table: wnf.Table | None = None, vocab: Vocab | None = None):
        self.dataset = dataset
        self.table = table or wnf.Table.load()
        self.vocab = vocab or Vocab.load(dataset.vocab_path)
        if self.vocab.sha256 != dataset.manifest["tokenizer"]["vocab_sha256"]:
            raise ValueError("vocabulary digest differs from manifest")
        seen: set[bytes] = set()
        self.shards: list[list[Shard]] = []
        for i, source in enumerate(dataset.sources):
            row = []
            for h, _ in enumerate(source["shards"]):
                row.append(self._build_shard(i, h, seen))
            self.shards.append(row)
        self.summary = {"format": "wren-plan-v1", "dataset_manifest_sha256": dataset.manifest_sha256,
                        "vocab_sha256": self.vocab.sha256, "normalization": "WNF-1",
                        "sources": [{"name": dataset.sources[i]["name"],
                                     "shards": [s.summary() for s in row]}
                                    for i, row in enumerate(self.shards)]}
        self.plan_id = hashlib.sha256(canonical_json(self.summary)).hexdigest()
        self.source_sizes = [sum(len(s.samples) for s in row) for row in self.shards]

    def _build_shard(self, i: int, h: int, seen: set[bytes]) -> Shard:
        shard = Shard()
        shard.source, shard.index = i, h
        shard.name = self.dataset.sources[i]["shards"][h]["name"]
        records = self.dataset.records(i, h)
        shard.documents = len(records)
        shard.keepers, shard.duplicates, shard.empty = [], 0, 0
        stream: list[int] = []
        shard.doc_starts, shard.doc_records, shard.doc_hashes = [], [], []
        for d, raw in enumerate(records):
            text = wnf.normalize(raw, self.table)
            if not text:
                shard.empty += 1
                continue
            digest = hashlib.sha256(text).digest()
            if digest in seen:
                shard.duplicates += 1
                continue
            seen.add(digest)
            shard.keepers.append(d)
            tokens = self.vocab.encode(text)[:MAX_DOC]
            tokens.append(EOS)
            shard.doc_starts.append(len(stream))
            shard.doc_records.append(d)
            shard.doc_hashes.append(digest.hex())
            stream.extend(tokens)
        shard.doc_starts.append(len(stream))
        full, tail = divmod(len(stream), SAMPLE)
        shard.padding = 0
        if tail >= MIN_TAIL:
            shard.padding = SAMPLE - tail
            stream.extend([PAD] * shard.padding)
            full += 1
        shard.samples = [struct.pack("<129H", *stream[k * SAMPLE:(k + 1) * SAMPLE]) for k in range(full)]
        return shard

    def tokens(self, sample_id: int) -> bytes:
        i, h, k = split_sid(sample_id)
        return self.shards[i][h].samples[k]

    def has(self, sample_id: int) -> bool:
        try:
            i, h, k = split_sid(sample_id)
            return i < len(self.shards) and h < len(self.shards[i]) and k < len(self.shards[i][h].samples)
        except ValueError:
            return False

    def documents(self, sample_id: int) -> dict:
        i, h, k = split_sid(sample_id)
        result = self.shards[i][h].spans(k)
        result["spans"] = [{"source": i, "shard": h, **span} for span in result["spans"]]
        return result

    def keepers(self) -> list[list[list[int]]]:
        return [[list(s.keepers) for s in row] for row in self.shards]

    def write_store(self, path: Path) -> None:
        """Flat sample store for replay: JSON index line, then u16 rows."""
        index, offset = [], 0
        for i, row in enumerate(self.shards):
            for h, shard in enumerate(row):
                index.append([i, h, len(shard.samples), offset])
                offset += len(shard.samples)
        header = json.dumps({"format": "s20-sample-store-v1", "plan_id": self.plan_id,
                             "shards": index}, separators=(",", ":")).encode()
        with path.open("wb") as stream:
            stream.write(struct.pack("<Q", len(header)))
            stream.write(header)
            for row in self.shards:
                for shard in row:
                    stream.write(b"".join(shard.samples))


def rows_digest(samples: list[bytes]) -> str:
    """SHA-256 of concatenated 129 x u16le rows, the audited tokens_sha256."""
    return hashlib.sha256(b"".join(samples)).hexdigest()
