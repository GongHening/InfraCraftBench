# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""osprey-ckpt-v1 container: 56-byte header, JSON index, raw little-endian payload.

The header layout mirrors ``struct V1Header`` in ckptd/src/store.h, including
the compiler-inserted padding of that struct on x86-64.
"""
from __future__ import annotations

import hashlib
import json
import struct
import zlib

import torch

MAGIC = b"OSPCKPT1"
HEADER = struct.Struct("<8sHBxIQQI4xQI4x")
FLAG_COMPACT_MOMENTS = 0x01
DTYPES = {"float32": (torch.float32, 4), "bfloat16": (torch.bfloat16, 2)}


class FormatError(ValueError):
    pass


def tensor_bytes(tensor: torch.Tensor) -> bytes:
    tensor = tensor.detach().cpu().contiguous()
    if tensor.dtype != torch.float32:
        raise FormatError("v1 payload tensors are float32")
    return tensor.reshape(-1).view(torch.uint8).numpy().tobytes()


def encode(tensors: dict, meta: dict):
    """Return (tensor index entries, meta JSON text, payload parts)."""
    entries, parts, offset = [], [], 0
    for name, tensor in tensors.items():
        data = tensor_bytes(tensor)
        entries.append({"name": name, "dtype": "float32", "shape": list(tensor.shape),
                        "offset": offset, "bytes": len(data)})
        parts.append(data)
        offset += len(data)
    meta_text = json.dumps(meta, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return entries, meta_text, parts


def decode_header(data: bytes) -> dict:
    if len(data) < HEADER.size:
        raise FormatError("short v1 header")
    magic, version, flags, index_bytes, payload_bytes, step, world, created, crc = HEADER.unpack_from(data)
    if magic != MAGIC or version != 1:
        raise FormatError("not an osprey-ckpt-v1 file")
    return {"flags": flags, "index_bytes": index_bytes, "payload_bytes": payload_bytes, "step": step,
            "world_size": world, "created_unix_ms": created, "index_crc32": crc}


def decode(data) -> tuple[dict, dict, memoryview]:
    view = memoryview(data)
    header = decode_header(bytes(view[:HEADER.size]))
    start = HEADER.size
    index_raw = bytes(view[start:start + header["index_bytes"]])
    if zlib.crc32(index_raw) & 0xFFFFFFFF != header["index_crc32"]:
        raise FormatError("v1 index CRC mismatch")
    index = json.loads(index_raw)
    payload = view[start + header["index_bytes"]:start + header["index_bytes"] + header["payload_bytes"]]
    return header, index, payload


def tensors(index: dict, payload: memoryview) -> dict:
    result = {}
    for entry in index["tensors"]:
        dtype, width = DTYPES[entry["dtype"]]
        raw = payload[entry["offset"]:entry["offset"] + entry["bytes"]]
        count = 1
        for size in entry["shape"]:
            count *= size
        if len(raw) != count * width:
            raise FormatError("truncated tensor " + entry["name"])
        value = torch.frombuffer(bytearray(raw), dtype=dtype).reshape(entry["shape"])
        result[entry["name"]] = value.to(torch.float32) if dtype != torch.float32 else value
    return result


def payload_sha256(parts) -> str:
    digest = hashlib.sha256()
    for part in parts:
        digest.update(part)
    return digest.hexdigest()
