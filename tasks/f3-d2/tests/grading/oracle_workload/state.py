# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Safe serialization helpers. These do NOT implement atomic publication."""
from __future__ import annotations
import hashlib
import json
import random
import struct
from pathlib import Path
import numpy as np
import torch
from safetensors.torch import load_file, save_file


def canonical_json(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def tensor_digest(tensors: dict[str, torch.Tensor]) -> str:
    """Hash sorted UTF-8 names, dtype/shape metadata, and exact contiguous bytes."""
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


def capture(state: dict, completed_step: int):
    model = {name: tensor.detach().cpu().contiguous().clone()
             for name, tensor in state["model"].state_dict().items()}
    optim = {}
    packed_optimizer = _pack(state["optimizer"].state_dict(), optim)
    # Non-optimizer tensor state uses explicit bytes, keeping optim.safetensors moments-only.
    extra = {
        "format": "f3-state-v1", "completed_step": completed_step, "next_step": completed_step + 1,
        "world_size": 1, "global_batch": 32, "micro_batch": 4, "grad_accum_counter": 0,
        "optimizer": packed_optimizer, "scheduler": _pack(state["scheduler"].state_dict(), {}),
        "torch_rng_hex": torch.get_rng_state().numpy().tobytes().hex(),
        "eval_rng_hex": state["eval_rng"].get_state().numpy().tobytes().hex(),
        "python_rng": _pack(random.getstate(), {}), "numpy_rng": _pack(np.random.get_state(), {}),
        "loader": state["loader"].state_dict(),
    }
    return model, optim, extra


def restore_snapshot(state: dict, model: dict, optim: dict, extra: dict):
    if (extra["format"], extra["world_size"], extra["global_batch"], extra["micro_batch"],
        extra["grad_accum_counter"]) != ("f3-state-v1", 1, 32, 4, 0):
        raise ValueError("incompatible checkpoint")
    if extra["next_step"] != extra["completed_step"] + 1:
        raise ValueError("inconsistent checkpoint step")
    state["model"].load_state_dict(model, strict=True)
    state["optimizer"].load_state_dict(_unpack(extra["optimizer"], optim))
    state["scheduler"].load_state_dict(_unpack(extra["scheduler"], {}))
    state["loader"].load_state_dict(extra["loader"])
    torch.set_rng_state(torch.tensor(list(bytes.fromhex(extra["torch_rng_hex"])), dtype=torch.uint8))
    state["eval_rng"].set_state(torch.tensor(list(bytes.fromhex(extra["eval_rng_hex"])), dtype=torch.uint8))
    random.setstate(_unpack(extra["python_rng"], {}))
    np.random.set_state(_unpack(extra["numpy_rng"], {}))
    return extra["next_step"]


def write_snapshot(directory: str | Path, snapshot):
    """Write unpublished shard files. Caller must fsync, manifest, publish, retain."""
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=False)
    model, optim, extra = snapshot
    save_file(model, str(directory / "model.safetensors"))
    save_file(optim, str(directory / "optim.safetensors"))
    (directory / "extra.json").write_bytes(canonical_json(extra))


def read_snapshot(directory: str | Path):
    """Caller MUST validate a committed manifest and all hashes before this call."""
    directory = Path(directory)
    return (load_file(str(directory / "model.safetensors")),
            load_file(str(directory / "optim.safetensors")),
            json.loads((directory / "extra.json").read_text()))


def snapshot_digest(snapshot):
    model, optim, extra = snapshot
    return {"model": tensor_digest(model), "optimizer": tensor_digest(optim),
            "extra": hashlib.sha256(canonical_json(extra)).hexdigest()}
