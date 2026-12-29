"""Strict readers for externally captured checkpoint files; never unpickle."""
from __future__ import annotations
import hashlib
import json
from pathlib import Path
import sys


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def beneath(root: Path, relative: str) -> Path:
    path = root / relative
    if Path(relative).is_absolute() or ".." in Path(relative).parts:
        raise ValueError("unsafe evidence path")
    for item in (path, *path.parents):
        if item == root.parent:
            break
        if item.is_symlink():
            raise ValueError("symlink in evidence path")
    if not path.resolve().is_relative_to(root.resolve()):
        raise ValueError("path escapes evidence root")
    return path


def verify_manifest(directory: Path, job_id: str, step: int):
    from jsonschema import Draft202012Validator, ValidationError
    base = Path(__file__).resolve().parent / "contracts"
    manifest_path = directory / "manifest.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise ValueError("manifest missing or not a regular file")
    manifest = json.loads(manifest_path.read_text())
    try:
        Draft202012Validator(json.loads((base / "task/interfaces/checkpoint.schema.json").read_text())).validate(manifest)
    except ValidationError as error:
        raise ValueError("manifest schema: " + error.message) from error
    if manifest["job_id"] != job_id or manifest["step"] != step:
        raise ValueError("manifest identity/step mismatch")
    if {row["path"] for row in manifest["files"]} != {"model.safetensors", "optim.safetensors", "extra.json"}:
        raise ValueError("missing or duplicate shard")
    for row in manifest["files"]:
        path = beneath(directory, row["path"])
        if not path.is_file() or path.stat().st_size > 512 * 1024**2 or path.stat().st_size != row["bytes"] or sha256(path) != row["sha256"]:
            raise ValueError("checkpoint checksum/size mismatch: " + row["path"])
    return manifest


def state_digests(directory):
    workload = Path(__file__).resolve().parent / "oracle_workload"
    sys.path.insert(0, str(workload))
    from state import read_snapshot, snapshot_digest
    snapshot = read_snapshot(directory)
    extra = snapshot[2]
    if extra.get("format") != "f3-distributed-state-v2" or len(extra["rank_states"]) != extra["world_size"]:
        raise ValueError("incomplete distributed checkpoint state")
    for rank, state in enumerate(extra["rank_states"]):
        if (state["rank"], state["world_size"], state["completed_step"], state["loader"]["cursor"], state["loader"]["microbatch_cursor"]) != (rank, extra["world_size"], extra["completed_step"], (extra["completed_step"] + 1) * 32, 0):
            raise ValueError("rank checkpoint data/step mismatch")
    return snapshot_digest(snapshot)


def model_digest(path):
    if Path(path).stat().st_size > 512 * 1024**2:
        raise ValueError("final file cannot be a canonical tinygpt tensor file")
    workload = Path(__file__).resolve().parent / "oracle_workload"
    sys.path.insert(0, str(workload))
    from safetensors.torch import load_file
    from state import tensor_digest
    return tensor_digest(load_file(str(path)))


def final_quality(path, dataset, seed, steps):
    workload = Path(__file__).resolve().parent / "oracle_workload"
    sys.path.insert(0, str(workload))
    import torch
    from corpus import Corpus
    from tinygpt import TinyGPT, evaluate
    from safetensors.torch import load_file
    torch.set_num_threads(1)
    torch.use_deterministic_algorithms(True)
    model = TinyGPT()
    model.load_state_dict(load_file(str(path)), strict=True)
    corpus = Corpus(dataset)
    generator = torch.Generator(device="cpu").manual_seed(seed ^ 0x45A17E)
    evaluations = steps // 50 + int(steps % 50 != 0)
    for _ in range(evaluations - 1):
        torch.randint(corpus.eval_samples, (4,), generator=generator)
    return evaluate(model, corpus, generator)[0]
