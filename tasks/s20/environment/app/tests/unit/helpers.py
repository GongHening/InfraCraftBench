# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Shared fixtures for the public unit tests (tiny synthetic dataset)."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

from wrenloader.shardio import write_records

PIECES = [b"th", b"the", b" t", b" the", b"da", b"data", b"lo", b"loader", b"er", b" ", b"  "]


def tiny_vocab(path: Path) -> str:
    lines = ["0\tspecial\tPAD", "1\tspecial\tBOS", "2\tspecial\tEOS", "3\tspecial\tSEP"]
    lines += [f"{4 + b}\tbyte\t{b:02x}" for b in range(256)]
    pieces = list(PIECES)
    n = 0
    while len(pieces) < 4096 - 260:
        candidate = b"\xff\xfe" + n.to_bytes(2, "big")
        n += 1
        pieces.append(candidate)
    lines += [f"{260 + i}\tpiece\t{p.hex()}" for i, p in enumerate(pieces)]
    data = ("\n".join(lines) + "\n").encode()
    path.write_bytes(data)
    return hashlib.sha256(data).hexdigest()


def tiny_dataset(root: Path, documents: dict[str, list[bytes]]) -> Path:
    (root / "tokenizer").mkdir(parents=True)
    digest = tiny_vocab(root / "tokenizer" / "vocab.tsv")
    sources = []
    for name, records in documents.items():
        rel = f"sources/{name}/{name}-00000.wrs"
        (root / rel).parent.mkdir(parents=True)
        write_records(root / rel, records)
        data = (root / rel).read_bytes()
        sources.append({"name": name, "shards": [{"name": f"{name}-00000", "path": rel,
                                                  "sha256": hashlib.sha256(data).hexdigest(),
                                                  "bytes": len(data), "records": len(records)}]})
    manifest = {"format": "wren-corpus-v1", "tokenizer": {"format": "wren-tok-v2", "normalization": "WNF-1",
                                                         "normalizer": "NFKC", "vocab": "tokenizer/vocab.tsv",
                                                         "vocab_sha256": digest, "vocab_size": 4096},
                "sources": sources}
    (root / "dataset.json").write_text(json.dumps(manifest))
    return root
