"""Reader for wren-shard-v1 (.wrs) files and the wren-corpus-v1 manifest."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import struct
import zlib

MAGIC = b"WRS1"
NAME = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")


def read_records(data: bytes) -> list[bytes]:
    if len(data) < 16 or data[:4] != MAGIC:
        raise ValueError("not a wren-shard-v1 file")
    version, count = struct.unpack_from("<IQ", data, 4)
    if version != 1:
        raise ValueError("unsupported shard version")
    offset, records = 16, []
    for _ in range(count):
        if offset + 8 > len(data):
            raise ValueError("truncated record header")
        length, crc = struct.unpack_from("<II", data, offset)
        offset += 8
        payload = data[offset:offset + length]
        if len(payload) != length or zlib.crc32(payload) & 0xFFFFFFFF != crc:
            raise ValueError("truncated or corrupt record")
        records.append(payload)
        offset += length
    if offset != len(data):
        raise ValueError("trailing bytes after declared records")
    return records


def canonical_json(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                      allow_nan=False).encode("ascii")


class Dataset:
    """Validated wren-corpus-v1 directory. Only manifest order defines indices."""

    def __init__(self, root: Path, verify_files: bool = True):
        self.root = Path(root)
        raw = (self.root / "dataset.json").read_bytes()
        self.manifest_sha256 = hashlib.sha256(raw).hexdigest()
        manifest = json.loads(raw)
        self.manifest = manifest
        if manifest.get("format") != "wren-corpus-v1":
            raise ValueError("unsupported dataset format")
        tok = manifest["tokenizer"]
        fixed = {"format": "wren-tok-v2", "normalization": "WNF-1", "vocab_size": 4096,
                 "max_doc_tokens": 2048, "sample_tokens": 129, "min_tail_tokens": 64}
        for key, value in fixed.items():
            if tok.get(key) != value:
                raise ValueError("tokenizer field differs from the v2 contract: " + key)
        self.vocab_path = self._inside(tok["vocab"])
        vocab_bytes = self.vocab_path.read_bytes()
        if hashlib.sha256(vocab_bytes).hexdigest() != tok["vocab_sha256"]:
            raise ValueError("vocabulary digest mismatch")
        self.sources = []
        names = set()
        for source in manifest["sources"]:
            if not NAME.fullmatch(source["name"]) or source["name"] in names:
                raise ValueError("invalid or duplicate source name")
            names.add(source["name"])
            shard_names = set()
            shards = []
            for shard in source["shards"]:
                if not NAME.fullmatch(shard["name"]) or shard["name"] in shard_names:
                    raise ValueError("invalid or duplicate shard name")
                shard_names.add(shard["name"])
                path = self._inside(shard["path"])
                if verify_files:
                    data = path.read_bytes()
                    if len(data) != shard["bytes"] or hashlib.sha256(data).hexdigest() != shard["sha256"]:
                        raise ValueError("shard digest mismatch: " + shard["name"])
                shards.append({"name": shard["name"], "path": path, "records": shard["records"]})
            if not shards or len(shards) >= 1 << 24:
                raise ValueError("source shard count out of range")
            self.sources.append({"name": source["name"], "shards": shards})
        if not 1 <= len(self.sources) <= 255:
            raise ValueError("source count out of range")
        evaluation = manifest["eval"]
        self.eval_path = self._inside(evaluation["path"])

    def _inside(self, relative: str) -> Path:
        path = (self.root / relative).resolve()
        if not path.is_relative_to(self.root.resolve()) or not path.is_file():
            raise ValueError("dataset path escapes root or is missing: " + relative)
        return path

    def records(self, source: int, shard: int) -> list[bytes]:
        entry = self.sources[source]["shards"][shard]
        records = read_records(entry["path"].read_bytes())
        if len(records) != entry["records"]:
            raise ValueError("record count differs from manifest")
        return records
