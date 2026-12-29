# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable trainer-state capture, restore, digests and member encoding (no pickle).

Persistence, atomic publication and retention are platform work; this module only
defines what the trainer state is and how it is turned into bytes and back.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import struct

import torch

import blobcodec

EXTRA_FORMAT = "rlpost-trainer-state-v1"


def canonical_json(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode()


def tensor_digest(tensors) -> str:
    """Hash sorted names, dtype/shape metadata and exact contiguous bytes (F3 algorithm)."""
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


def _key_order(item):
    key = item[0]
    return (type(key).__name__, key if isinstance(key, (int, str)) else repr(key))


def _pack(value, tensors):
    if isinstance(value, torch.Tensor):
        key = "tensor_%06d" % len(tensors)
        tensors[key] = value.detach().cpu().contiguous().clone()
        return {"$tensor": key}
    if isinstance(value, tuple):
        return {"$tuple": [_pack(item, tensors) for item in value]}
    if isinstance(value, list):
        return [_pack(item, tensors) for item in value]
    if isinstance(value, dict):
        return {"$dict": [[_pack(k, tensors), _pack(v, tensors)] for k, v in sorted(value.items(), key=_key_order)]}
    if isinstance(value, float):
        return {"$float64": struct.pack("<d", value).hex()}
    if value is None or type(value) in (str, int, bool):
        return value
    raise TypeError("unsupported trainer state value: " + type(value).__name__)


def _unpack(value, tensors):
    if isinstance(value, list):
        return [_unpack(item, tensors) for item in value]
    if not isinstance(value, dict):
        return value
    if len(value) != 1:
        raise ValueError("invalid tagged state")
    if "$tensor" in value:
        return tensors[value["$tensor"]].clone()
    if "$float64" in value:
        return struct.unpack("<d", bytes.fromhex(value["$float64"]))[0]
    if "$tuple" in value:
        return tuple(_unpack(item, tensors) for item in value["$tuple"])
    if "$dict" in value:
        return {_unpack(k, tensors): _unpack(v, tensors) for k, v in value["$dict"]}
    raise ValueError("unknown state tag")


@dataclass
class Snapshot:
    model: dict
    optim: dict
    extra: dict


class TrainerState:
    """The complete numerical state of the trainer: model, AdamW, LR scheduler and trainer RNG."""

    def __init__(self, model, optimizer, scheduler, rng):
        self.model, self.optimizer, self.scheduler, self.rng = model, optimizer, scheduler, rng

    def capture(self, updates_applied: int, version: int) -> Snapshot:
        model = {name: tensor.detach().cpu().contiguous().clone() for name, tensor in self.model.state_dict().items()}
        optim = {}
        extra = {"format": EXTRA_FORMAT, "updates_applied": updates_applied, "version": version,
                 "optimizer": _pack(self.optimizer.state_dict(), optim),
                 "scheduler": _pack(self.scheduler.state_dict(), {}),
                 "trainer_rng_hex": self.rng.get_state().numpy().tobytes().hex()}
        return Snapshot(model, optim, extra)

    def restore(self, snapshot: Snapshot) -> int:
        """Load a snapshot completely; returns its updates_applied."""
        extra = snapshot.extra
        if extra.get("format") != EXTRA_FORMAT or type(extra.get("updates_applied")) is not int:
            raise ValueError("incompatible trainer snapshot")
        self.model.load_state_dict(snapshot.model, strict=True)
        self.optimizer.load_state_dict(_unpack(extra["optimizer"], snapshot.optim))
        self.scheduler.load_state_dict(_unpack(extra["scheduler"], {}))
        self.rng.set_state(torch.tensor(list(bytes.fromhex(extra["trainer_rng_hex"])), dtype=torch.uint8))
        return extra["updates_applied"]

    def weights(self) -> dict:
        """Detached copy of the policy tensors for publication."""
        return {name: tensor.detach().cpu().contiguous().clone() for name, tensor in self.model.state_dict().items()}

    def digests(self, updates_applied: int, version: int) -> dict:
        return snapshot_digests(self.capture(updates_applied, version))


def snapshot_digests(snapshot: Snapshot) -> dict:
    return {"param_sha256": tensor_digest(snapshot.model), "optim_sha256": tensor_digest(snapshot.optim),
            "extra_sha256": hashlib.sha256(canonical_json(snapshot.extra)).hexdigest()}


def snapshot_members(snapshot: Snapshot) -> dict:
    """Name -> bytes for a checkpoint: two chunked blobs plus canonical extra JSON."""
    members = {}
    for part, tensors in (("model", snapshot.model), ("optim", snapshot.optim)):
        header, chunks = blobcodec.encode(tensors)
        members[part + "/header.json"] = canonical_json(header)
        for index, chunk in enumerate(chunks):
            members["%s/chunk-%04d" % (part, index)] = chunk
    members["extra.json"] = canonical_json(snapshot.extra)
    return members


def snapshot_from_members(members: dict) -> Snapshot:
    parts = {}
    for part in ("model", "optim"):
        header = json.loads(members[part + "/header.json"])
        chunks = [members["%s/chunk-%04d" % (part, i)] for i in range(len(header["chunks"]))]
        parts[part] = blobcodec.decode(header, chunks)
    return Snapshot(parts["model"], parts["optim"], json.loads(members["extra.json"]))
