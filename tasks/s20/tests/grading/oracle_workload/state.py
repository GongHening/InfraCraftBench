# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable S20 checkpoint codec and digest helpers.

These helpers do NOT gather ranks, publish atomically, fence old processes or
choose what to restore; trainkit owns those decisions (checkpoint.md).
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import random
import struct

import numpy as np
import torch
from safetensors.torch import load_file, save_file


def canonical_json(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                      allow_nan=False).encode("ascii")


def tensor_digest(tensors: dict) -> str:
    """Hash sorted names, dtype/shape metadata and exact contiguous bytes."""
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


def dropout_seed(seed: int, step: int, microbatch: int) -> int:
    payload = b"dropout\0" + struct.pack("<QQQ", seed, step, microbatch)
    return int.from_bytes(hashlib.sha256(payload).digest()[:8], "little") & ((1 << 63) - 1)


def sample_digest(ids) -> str:
    return hashlib.sha256(b"".join(struct.pack("<Q", i) for i in ids)).hexdigest()


def rows_bytes(x: torch.Tensor, y: torch.Tensor) -> bytes:
    """Reconstruct the four 129-token rows as u16 little-endian bytes."""
    rows = torch.cat([x, y[:, -1:]], dim=1)
    return rows.to(torch.int32).numpy().astype("<u2").tobytes()


def _pack(value, tensors):
    if isinstance(value, torch.Tensor):
        key = "tensor_%06d" % len(tensors)
        tensors[key] = value.detach().cpu().contiguous().clone()
        return {"$tensor": key}
    if isinstance(value, np.ndarray):
        return {"$array": {"dtype": value.dtype.str, "shape": list(value.shape), "hex": value.tobytes().hex()}}
    if isinstance(value, np.generic):
        return _pack(value.item(), tensors)
    if isinstance(value, tuple):
        return {"$tuple": [_pack(item, tensors) for item in value]}
    if isinstance(value, list):
        return [_pack(item, tensors) for item in value]
    if isinstance(value, dict):
        return {"$dict": [[_pack(key, tensors), _pack(item, tensors)] for key, item in value.items()]}
    if isinstance(value, float):
        return {"$float64": struct.pack("<d", value).hex()}
    if value is None or type(value) in (str, int, bool):
        return value
    raise TypeError("unsupported checkpoint state: " + type(value).__name__)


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
        return {_unpack(key, tensors): _unpack(item, tensors) for key, item in value["$dict"]}
    if "$array" in value:
        data = value["$array"]
        dtype = np.dtype(data["dtype"])
        if dtype.hasobject:
            raise ValueError("object arrays are forbidden")
        return np.frombuffer(bytes.fromhex(data["hex"]), dtype=dtype).reshape(data["shape"]).copy()
    raise ValueError("unknown state tag")


def capture(state: dict, completed_step: int, rank: int, world_size: int):
    """One rank's detached snapshot: (model tensors, optimizer tensors, extra)."""
    model = {name: tensor.detach().cpu().contiguous().clone()
             for name, tensor in state["model"].state_dict().items()}
    optim: dict = {}
    extra = {
        "completed_step": completed_step, "world_size": world_size,
        "optimizer": _pack(state["optimizer"].state_dict(), optim),
        "scheduler": _pack(state["scheduler"].state_dict(), {}),
        "eval_rng_hex": state["eval_rng"].get_state().numpy().tobytes().hex(),
        "rank_state": {"rank": rank, "torch_rng_hex": torch.get_rng_state().numpy().tobytes().hex(),
                       "python_rng": _pack(random.getstate(), {}),
                       "numpy_rng": _pack(np.random.get_state(), {}),
                       "loader": state["loader"].state_dict()},
    }
    return model, optim, extra


def combine(snapshots):
    """Pure helper: verify one cohort/step and build s20-distributed-state-v1."""
    world_size = len(snapshots)
    model, optim, first = snapshots[0]
    for rank, (rank_model, rank_optim, extra) in enumerate(snapshots):
        if (extra["rank_state"]["rank"], extra["world_size"], extra["completed_step"]) != (
                rank, world_size, first["completed_step"]):
            raise ValueError("mixed checkpoint cohort or step")
        if tensor_digest(rank_model) != tensor_digest(model) or tensor_digest(rank_optim) != tensor_digest(optim):
            raise ValueError("rank model/optimizer disagreement")
    step = first["completed_step"]
    return model, optim, {"format": "s20-distributed-state-v1", "world_size": world_size,
                          "completed_step": step, "next_step": step + 1,
                          "optimizer": first["optimizer"], "scheduler": first["scheduler"],
                          "eval_rng_hex": first["eval_rng_hex"],
                          "rank_states": [s[2]["rank_state"] for s in snapshots]}


def write_snapshot(directory, snapshot) -> dict:
    """Write unpublished files and return their manifest entries; caller publishes."""
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=False)
    model, optim, extra = snapshot
    save_file(model, str(directory / "model.safetensors"))
    save_file(optim, str(directory / "optim.safetensors"))
    (directory / "extra.json").write_bytes(canonical_json(extra))
    entries = []
    for name in ("model.safetensors", "optim.safetensors", "extra.json"):
        data = (directory / name).read_bytes()
        entries.append({"path": name, "sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)})
    return {"files": entries}


def read_snapshot(directory):
    """Caller MUST have validated the manifest and file digests first."""
    directory = Path(directory)
    return (load_file(str(directory / "model.safetensors")), load_file(str(directory / "optim.safetensors")),
            json.loads((directory / "extra.json").read_text()))


def restore_shared(state: dict, model: dict, optim: dict, extra: dict) -> int:
    """Restore rank-independent state; returns the next step."""
    if extra.get("format") != "s20-distributed-state-v1" or extra["next_step"] != extra["completed_step"] + 1:
        raise ValueError("incompatible distributed checkpoint")
    state["model"].load_state_dict(model, strict=True)
    state["optimizer"].load_state_dict(_unpack(extra["optimizer"], optim))
    state["scheduler"].load_state_dict(_unpack(extra["scheduler"], {}))
    state["eval_rng"].set_state(torch.tensor(list(bytes.fromhex(extra["eval_rng_hex"])), dtype=torch.uint8))
    return extra["next_step"]


def restore_rank_rng(rank_state: dict) -> None:
    torch.set_rng_state(torch.tensor(list(bytes.fromhex(rank_state["torch_rng_hex"])), dtype=torch.uint8))
    random.setstate(_unpack(rank_state["python_rng"], {}))
    np.random.set_state(_unpack(rank_state["numpy_rng"], {}))


def snapshot_digest(snapshot) -> dict:
    model, optim, extra = snapshot
    return {"model": tensor_digest(model), "optimizer": tensor_digest(optim)}
