# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable chunked tensor blob codec and object naming helpers.

A tensor set is serialized as the concatenation of its tensors' contiguous
little-endian bytes in sorted-name order, split into chunks of exactly
CHUNK_BYTES (the last chunk may be shorter). The header describes the layout.
Header validation and digest recomputation are pure Python; only the tensor
conversion functions import torch.
"""
from __future__ import annotations

import hashlib
import json
import re
import struct

FORMAT = "rlpost-blob-v1"
WEIGHTS_FORMAT = "rlpost-weights-v1"
CHUNK_BYTES = 4194304
DTYPES = {"float32": 4, "int64": 8}
HEX64 = re.compile(r"^[0-9a-f]{64}$")
HEADER_KEYS = {"format", "tensors", "total_bytes", "chunk_bytes", "chunks", "tensor_sha256"}


def canonical_json(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode()


def version_prefix(job_id: str, version: int) -> str:
    if type(version) is not int or not 0 <= version < 1 << 63:
        raise ValueError("version must be a non-negative int64")
    return "jobs/%s/versions/%019d/" % (job_id, version)


def shard_key(job_id: str, version: int, index: int) -> str:
    return version_prefix(job_id, version) + "shard-%04d" % index


def manifest_key(job_id: str, version: int) -> str:
    return version_prefix(job_id, version) + "manifest.json"


def latest_key(job_id: str) -> str:
    return "jobs/%s/LATEST" % job_id


def checkpoint_prefix(job_id: str, version: int) -> str:
    return "jobs/%s/checkpoints/%019d/" % (job_id, version)


def validate_header(header: dict) -> None:
    if not isinstance(header, dict) or not HEADER_KEYS <= set(header) or header["format"] != FORMAT:
        raise ValueError("blob header fields differ from rlpost-blob-v1")
    if header["chunk_bytes"] != CHUNK_BYTES or type(header["total_bytes"]) is not int or header["total_bytes"] < 0:
        raise ValueError("invalid chunk size or total")
    offset, names = 0, []
    for item in header["tensors"]:
        if set(item) != {"name", "dtype", "shape", "offset", "nbytes"} or item["dtype"] not in DTYPES:
            raise ValueError("invalid tensor layout entry")
        count = 1
        for dim in item["shape"]:
            if type(dim) is not int or dim < 0:
                raise ValueError("invalid tensor shape")
            count *= dim
        if item["offset"] != offset or item["nbytes"] != count * DTYPES[item["dtype"]]:
            raise ValueError("tensor layout is not contiguous")
        offset += item["nbytes"]
        names.append(item["name"])
    if names != sorted(names) or len(set(names)) != len(names) or offset != header["total_bytes"]:
        raise ValueError("tensor names must be unique and sorted; sizes must sum to total_bytes")
    chunks = header["chunks"]
    expected = max(1, -(-header["total_bytes"] // CHUNK_BYTES))
    if not isinstance(chunks, list) or len(chunks) != expected:
        raise ValueError("chunk count differs from total_bytes / chunk_bytes")
    for index, chunk in enumerate(chunks):
        size = min(CHUNK_BYTES, header["total_bytes"] - index * CHUNK_BYTES)
        if chunk.get("index") != index or chunk.get("bytes") != size or not HEX64.match(str(chunk.get("sha256"))):
            raise ValueError("invalid chunk entry %d" % index)
    if not HEX64.match(str(header["tensor_sha256"])):
        raise ValueError("invalid tensor_sha256")


def digest_from_blob(header: dict, blob: bytes) -> str:
    """Pure-Python equivalent of state.tensor_digest over a decoded blob."""
    digest = hashlib.sha256()
    for item in header["tensors"]:
        metadata = canonical_json({"name": item["name"], "dtype": "torch." + item["dtype"], "shape": item["shape"]})
        payload = blob[item["offset"]:item["offset"] + item["nbytes"]]
        digest.update(struct.pack("<Q", len(metadata)))
        digest.update(metadata)
        digest.update(struct.pack("<Q", len(payload)))
        digest.update(payload)
    return digest.hexdigest()


def join_chunks(header: dict, chunks) -> bytes:
    validate_header(header)
    if len(chunks) != len(header["chunks"]):
        raise ValueError("chunk count mismatch")
    for entry, data in zip(header["chunks"], chunks):
        if len(data) != entry["bytes"] or hashlib.sha256(data).hexdigest() != entry["sha256"]:
            raise ValueError("chunk %d bytes or sha256 differ" % entry["index"])
    blob = b"".join(chunks)
    if digest_from_blob(header, blob) != header["tensor_sha256"]:
        raise ValueError("decoded tensors differ from tensor_sha256")
    return blob


def encode(tensors: dict) -> tuple:
    """Return (header, chunks) for a dict of float32/int64 CPU tensors."""
    import torch
    names = {torch.float32: "float32", torch.int64: "int64"}
    layout, parts, offset = [], [], 0
    for name in sorted(tensors):
        tensor = tensors[name].detach().cpu().contiguous()
        if tensor.dtype not in names:
            raise ValueError("unsupported tensor dtype: " + name)
        payload = tensor.reshape(-1).view(torch.uint8).numpy().tobytes()
        layout.append({"name": name, "dtype": names[tensor.dtype], "shape": list(tensor.shape),
                       "offset": offset, "nbytes": len(payload)})
        parts.append(payload)
        offset += len(payload)
    blob = b"".join(parts)
    chunks = [blob[i:i + CHUNK_BYTES] for i in range(0, len(blob), CHUNK_BYTES)] or [b""]
    header = {"format": FORMAT, "tensors": layout, "total_bytes": len(blob), "chunk_bytes": CHUNK_BYTES,
              "chunks": [{"index": i, "bytes": len(c), "sha256": hashlib.sha256(c).hexdigest()} for i, c in enumerate(chunks)],
              "tensor_sha256": ""}
    header["tensor_sha256"] = digest_from_blob(header, blob)
    return header, chunks


def decode(header: dict, chunks) -> dict:
    import torch
    blob = join_chunks(header, chunks)
    types = {"float32": torch.float32, "int64": torch.int64}
    result = {}
    for item in header["tensors"]:
        dtype = types[item["dtype"]]
        if item["nbytes"]:
            raw = bytearray(blob[item["offset"]:item["offset"] + item["nbytes"]])
            result[item["name"]] = torch.frombuffer(raw, dtype=dtype).reshape(item["shape"]).clone()
        else:
            result[item["name"]] = torch.empty(item["shape"], dtype=dtype)
    return result


def weights_manifest(job_id: str, tenant: str, version: int, header: dict, keys) -> dict:
    """Version manifest object: the blob header plus the object key of every chunk."""
    validate_header(header)
    if len(keys) != len(header["chunks"]):
        raise ValueError("one key per chunk is required")
    blob = dict(header)
    blob["chunks"] = [dict(entry, key=key) for entry, key in zip(header["chunks"], keys)]
    return {"format": WEIGHTS_FORMAT, "job_id": job_id, "tenant": tenant, "version": version,
            "param_sha256": header["tensor_sha256"], "blob": blob}
