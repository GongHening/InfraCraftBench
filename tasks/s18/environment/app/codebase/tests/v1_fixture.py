# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Writes small synthetic osprey-ckpt-v1 checkpoints for offline tests (stdlib only)."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import struct
import zlib

HEADER = struct.Struct("<8sHBxIQQI4xQI4x")


def write_v1(directory: Path, tensors: dict, meta: dict, step: int, world_size: int,
             compact: bool = False) -> Path:
    """tensors: name -> (shape, list of floats). Optionally stores */exp_avg_sq as bfloat16."""
    entries, payload = [], bytearray()
    for name, (shape, values) in tensors.items():
        if compact and name.endswith("/exp_avg_sq"):
            data = b"".join(struct.pack("<I", struct.unpack("<I", struct.pack("<f", v))[0] >> 16)[:2]
                            for v in values)
            dtype = "bfloat16"
        else:
            data = struct.pack(f"<{len(values)}f", *values)
            dtype = "float32"
        entries.append({"name": name, "dtype": dtype, "shape": list(shape), "offset": len(payload),
                        "bytes": len(data)})
        payload += data
    index = json.dumps({"tensors": entries, "meta": meta}, separators=(",", ":")).encode()
    header = HEADER.pack(b"OSPCKPT1", 1, 1 if compact else 0, len(index), len(payload), step, world_size,
                         1700000000000, zlib.crc32(index) & 0xFFFFFFFF)
    directory.mkdir(parents=True, exist_ok=True)
    blob = header + index + bytes(payload)
    (directory / "state.osck").write_bytes(blob)
    manifest = {"format": "osprey-ckpt-v1", "job_id": meta.get("job_id", "j-test"), "attempt_id": "a1",
                "step": step, "world_size": world_size, "file": "state.osck", "bytes": len(blob),
                "sha256": hashlib.sha256(blob).hexdigest(), "created_unix_ms": 1700000000000}
    (directory / "manifest.json").write_text(json.dumps(manifest))
    return directory
