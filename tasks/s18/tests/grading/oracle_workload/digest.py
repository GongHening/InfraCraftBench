# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable parameter digests emitted on the evaluator audit channel."""
from __future__ import annotations

import hashlib
import json
import struct

import torch


def canonical_json(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def tensor_digest(tensors) -> str:
    """Hash sorted names, dtype/shape metadata and the exact contiguous bytes."""
    digest = hashlib.sha256()
    for name, tensor in sorted(tensors.items()):
        tensor = tensor.detach().cpu().contiguous()
        metadata = canonical_json({"name": name, "dtype": str(tensor.dtype), "shape": list(tensor.shape)})
        payload = tensor.reshape(-1).view(torch.uint8).numpy().tobytes()
        digest.update(struct.pack("<Q", len(metadata)))
        digest.update(metadata)
        digest.update(struct.pack("<Q", len(payload)))
        digest.update(payload)
    return digest.hexdigest()


def dense_digest(model) -> str:
    return tensor_digest({k: v for k, v in model.state_dict().items() if not k.startswith("memory.")})


def full_digest(model) -> str:
    return tensor_digest(model.state_dict())
