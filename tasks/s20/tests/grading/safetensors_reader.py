"""Standard-library safetensors reader computing the workload's tensor_digest.

tensor_digest (workload/state.py) hashes, for each tensor in sorted name order,
u64le(len(meta)) || meta || u64le(len(payload)) || payload, where meta is the
canonical JSON {"name","dtype": str(torch dtype),"shape"} and payload is the raw
little-endian contiguous data, exactly the bytes safetensors stores.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import struct

from common import Missing, canonical

DTYPES = {"F64": ("torch.float64", 8), "F32": ("torch.float32", 4), "F16": ("torch.float16", 2),
          "BF16": ("torch.bfloat16", 2), "I64": ("torch.int64", 8), "I32": ("torch.int32", 4),
          "I16": ("torch.int16", 2), "I8": ("torch.int8", 1), "U8": ("torch.uint8", 1), "BOOL": ("torch.bool", 1)}


def read(path: Path) -> dict[str, tuple[str, list[int], bytes]]:
    data = path.read_bytes()
    if len(data) < 8:
        raise Missing(f"{path.name}: not a safetensors file")
    (length,) = struct.unpack_from("<Q", data, 0)
    if length > len(data) - 8 or length > 100_000_000:
        raise Missing(f"{path.name}: invalid safetensors header length")
    header = json.loads(data[8:8 + length])
    body = data[8 + length:]
    tensors = {}
    for name, entry in header.items():
        if name == "__metadata__":
            continue
        dtype, size = DTYPES.get(entry["dtype"], (None, None))
        if dtype is None:
            raise Missing(f"{path.name}: unsupported dtype {entry['dtype']}")
        start, end = entry["data_offsets"]
        count = 1
        for dim in entry["shape"]:
            count *= dim
        if not 0 <= start <= end <= len(body) or end - start != count * size:
            raise Missing(f"{path.name}: tensor {name} has inconsistent offsets")
        tensors[name] = (dtype, list(entry["shape"]), body[start:end])
    return tensors


def tensor_digest(tensors: dict[str, tuple[str, list[int], bytes]]) -> str:
    digest = hashlib.sha256()
    for name in sorted(tensors):
        dtype, shape, payload = tensors[name]
        metadata = canonical({"name": name, "dtype": dtype, "shape": shape})
        digest.update(struct.pack("<Q", len(metadata)))
        digest.update(metadata)
        digest.update(struct.pack("<Q", len(payload)))
        digest.update(payload)
    return digest.hexdigest()


def file_digest(path: Path) -> str:
    return tensor_digest(read(path))
