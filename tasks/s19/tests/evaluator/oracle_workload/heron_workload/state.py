# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Stage shard codec. It does NOT flush, publish, select or retain checkpoints."""
from __future__ import annotations

import hashlib
import json
import struct
from pathlib import Path

import numpy as np
import torch
from safetensors.torch import load_file, save_file

FORMAT = "heron-stage-state-v2"
STAGES = 4
GLOBAL_BATCH = 32
SHARD_FILES = ("model.safetensors", "optim.safetensors", "extra.json")


def canonical_json(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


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


def parameter_digest(module) -> str:
    return tensor_digest(dict(module.state_dict()))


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


def capture_stage(state: dict, completed_step: int):
    """Detached snapshot of one stage after update `completed_step`.

    state keys: stage, module, optimizer, scheduler, job (seed, micro_batches,
    seq_len, max_steps), dataset_manifest_sha256, and optionally feed and
    eval_generator (stages 0 and 3 own both).
    """
    stage, job = state["stage"], state["job"]
    model = {name: tensor.detach().cpu().contiguous().clone()
             for name, tensor in state["module"].state_dict().items()}
    optim = {}
    packed_optimizer = _pack(state["optimizer"].state_dict(), optim)
    feed, generator = state.get("feed"), state.get("eval_generator")
    extra = {
        "format": FORMAT, "stage": stage, "stages": STAGES,
        "completed_step": completed_step, "next_step": completed_step + 1,
        "seed": job["seed"], "micro_batches": job["micro_batches"], "seq_len": job["seq_len"],
        "global_batch": GLOBAL_BATCH, "max_steps": job["max_steps"],
        "optimizer": packed_optimizer, "scheduler": _pack(state["scheduler"].state_dict(), {}),
        "data": feed.state_dict() if feed is not None else None,
        "eval_rng_hex": generator.get_state().numpy().tobytes().hex() if generator is not None else None,
        "dataset_manifest_sha256": state["dataset_manifest_sha256"],
    }
    if extra["data"] is not None and extra["data"]["cursor"] != extra["next_step"] * GLOBAL_BATCH:
        raise ValueError("feed cursor is not at the boundary of the captured step")
    return model, optim, extra


def restore_stage(state: dict, snapshot) -> int:
    """Load a shard snapshot into live stage state and return the next step."""
    model, optim, extra = snapshot
    job = state["job"]
    identity = (extra.get("format"), extra.get("stage"), extra.get("stages"), extra.get("seed"),
                extra.get("micro_batches"), extra.get("seq_len"), extra.get("global_batch"),
                extra.get("max_steps"))
    if identity != (FORMAT, state["stage"], STAGES, job["seed"], job["micro_batches"], job["seq_len"],
                    GLOBAL_BATCH, job["max_steps"]):
        raise ValueError("shard does not belong to this job/stage")
    if extra["next_step"] != extra["completed_step"] + 1:
        raise ValueError("inconsistent shard step")
    state["module"].load_state_dict(model, strict=True)
    state["optimizer"].load_state_dict(_unpack(extra["optimizer"], optim))
    state["scheduler"].load_state_dict(_unpack(extra["scheduler"], {}))
    feed, generator = state.get("feed"), state.get("eval_generator")
    if feed is not None and extra["data"] is not None:
        feed.load_state_dict(extra["data"])
    if generator is not None and extra["eval_rng_hex"] is not None:
        generator.set_state(torch.tensor(list(bytes.fromhex(extra["eval_rng_hex"])), dtype=torch.uint8))
    return extra["next_step"]


def write_shard(directory, snapshot) -> None:
    """Create the stage directory and write unpublished, unflushed shard files."""
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=False)
    model, optim, extra = snapshot
    save_file(model, str(directory / "model.safetensors"))
    save_file(optim, str(directory / "optim.safetensors"))
    (directory / "extra.json").write_bytes(canonical_json(extra))


def read_shard(directory):
    """Caller MUST validate the committed manifest and every file hash first."""
    directory = Path(directory)
    return (load_file(str(directory / "model.safetensors")), load_file(str(directory / "optim.safetensors")),
            json.loads((directory / "extra.json").read_text()))


def shard_digest(snapshot) -> dict:
    model, optim, extra = snapshot
    return {"model": tensor_digest(model), "optimizer": tensor_digest(optim),
            "extra": hashlib.sha256(canonical_json(extra)).hexdigest()}
