# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Reader for osprey-ckpt-v1 checkpoints without numpy/torch."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import struct
import zlib

MAGIC = b"OSPCKPT1"
HEADER = struct.Struct("<8sHBxIQQI4xQI4x")
WIDTH = {"float32": 4, "bfloat16": 2}


class CheckpointError(Exception):
    pass


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


class V1Checkpoint:
    def __init__(self, directory):
        self.directory = Path(directory)
        manifest_path = self.directory / "manifest.json"
        if not manifest_path.is_file():
            raise CheckpointError("manifest.json missing")
        self.manifest = json.loads(manifest_path.read_text())
        if self.manifest.get("format") != "osprey-ckpt-v1":
            raise CheckpointError("unsupported format " + repr(self.manifest.get("format")))
        self.path = self.directory / self.manifest.get("file", "state.osck")
        with self.path.open("rb") as stream:
            raw = stream.read(HEADER.size)
            if len(raw) != HEADER.size:
                raise CheckpointError("short header")
            (magic, version, self.flags, index_bytes, self.payload_bytes, self.step, self.world_size,
             self.created_unix_ms, crc) = HEADER.unpack(raw)
            if magic != MAGIC or version != 1:
                raise CheckpointError("bad magic/version")
            index_raw = stream.read(index_bytes)
        if zlib.crc32(index_raw) & 0xFFFFFFFF != crc:
            raise CheckpointError("index CRC mismatch")
        self.index = json.loads(index_raw)
        self.payload_offset = HEADER.size + index_bytes
        self.tensors = {entry["name"]: entry for entry in self.index["tensors"]}

    @property
    def meta(self) -> dict:
        return self.index["meta"]

    def read(self, name: str) -> bytes:
        entry = self.tensors[name]
        with self.path.open("rb") as stream:
            stream.seek(self.payload_offset + entry["offset"])
            data = stream.read(entry["bytes"])
        if len(data) != entry["bytes"]:
            raise CheckpointError("truncated tensor " + name)
        return data

    def values(self, name: str, limit: int | None = None) -> list[float]:
        """Decode a tensor to Python floats (optionally only the first ``limit``)."""
        entry = self.tensors[name]
        data = self.read(name)
        if entry["dtype"] == "float32":
            fmt = "<f"
        elif entry["dtype"] == "bfloat16":
            raw = bytearray(len(data) * 2)
            raw[2::4], raw[3::4] = data[0::2], data[1::2]
            data = raw
            fmt = "<f"
        else:
            raise CheckpointError("unsupported dtype " + entry["dtype"])
        width = struct.calcsize(fmt)
        if limit is not None:
            data = data[:limit * width]
        return [value for (value,) in struct.iter_unpack(fmt, data)]

    def verify(self) -> list[str]:
        problems = []
        if self.path.stat().st_size != self.manifest.get("bytes"):
            problems.append("size differs from manifest")
        if sha256_file(self.path) != self.manifest.get("sha256"):
            problems.append("sha256 differs from manifest")
        return problems
