"""Pure-Python safetensors reader and the heron tensor digest (no torch, no pickle)."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import struct

DTYPES = {"F64": ("torch.float64", 8), "F32": ("torch.float32", 4), "F16": ("torch.float16", 2),
          "BF16": ("torch.bfloat16", 2), "I64": ("torch.int64", 8), "I32": ("torch.int32", 4),
          "I16": ("torch.int16", 2), "I8": ("torch.int8", 1), "U8": ("torch.uint8", 1), "BOOL": ("torch.bool", 1)}
MAX_FILE_BYTES = 1 << 30
MAX_HEADER_BYTES = 100_000_000


def canonical_json(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _reject(value):
    raise ValueError("non-finite JSON number " + value)


def read_tensors(path) -> dict:
    """{name: (torch dtype name, shape, bytes)}; raises ValueError for malformed files."""
    path = Path(path)
    size = path.stat().st_size
    if size < 8 or size > MAX_FILE_BYTES:
        raise ValueError(f"{path.name}: implausible safetensors size {size}")
    data = path.read_bytes()
    (length,) = struct.unpack_from("<Q", data, 0)
    if length > min(len(data) - 8, MAX_HEADER_BYTES):
        raise ValueError(f"{path.name}: header length out of range")
    header = json.loads(data[8:8 + length], parse_constant=_reject)
    if not isinstance(header, dict):
        raise ValueError(f"{path.name}: header is not an object")
    header.pop("__metadata__", None)
    base = 8 + length
    tensors, spans = {}, []
    for name, info in header.items():
        if not isinstance(info, dict) or set(info) != {"dtype", "shape", "data_offsets"}:
            raise ValueError(f"{path.name}: malformed entry {name!r}")
        if info["dtype"] not in DTYPES:
            raise ValueError(f"{path.name}: unsupported dtype {info['dtype']!r}")
        dtype, width = DTYPES[info["dtype"]]
        shape = info["shape"]
        if not isinstance(shape, list) or any(type(d) is not int or d < 0 for d in shape):
            raise ValueError(f"{path.name}: invalid shape for {name!r}")
        count = 1
        for dim in shape:
            count *= dim
        begin, end = info["data_offsets"]
        if type(begin) is not int or type(end) is not int or not 0 <= begin <= end or base + end > len(data):
            raise ValueError(f"{path.name}: tensor {name!r} outside the file")
        if end - begin != count * width:
            raise ValueError(f"{path.name}: tensor {name!r} byte length mismatch")
        tensors[name] = (dtype, list(shape), data[base + begin:base + end])
        spans.append((begin, end))
    position = 0
    for begin, end in sorted(spans):
        if begin != position:
            raise ValueError(f"{path.name}: overlapping or non-contiguous tensor data")
        position = end
    if base + position != len(data):
        raise ValueError(f"{path.name}: trailing bytes after tensor data")
    return tensors


def tensor_digest(tensors: dict) -> str:
    """Byte-identical to heron_workload.state.tensor_digest for the same tensors."""
    digest = hashlib.sha256()
    for name in sorted(tensors):
        dtype, shape, payload = tensors[name]
        metadata = canonical_json({"name": name, "dtype": dtype, "shape": shape})
        digest.update(struct.pack("<Q", len(metadata)))
        digest.update(metadata)
        digest.update(struct.pack("<Q", len(payload)))
        digest.update(payload)
    return digest.hexdigest()


def file_digest(path) -> str:
    return tensor_digest(read_tensors(path))


def extra_state(path):
    """(canonical digest, parsed value) of an extra.json shard file."""
    value = json.loads(Path(path).read_text(), parse_constant=_reject)
    return hashlib.sha256(canonical_json(value)).hexdigest(), value
