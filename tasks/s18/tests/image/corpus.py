"""Generate public deterministic S18 tokens and bind them to the image runtime."""
import hashlib
import importlib.metadata
import json
from pathlib import Path
import platform
import sys

import numpy as np
import torch


def save(path, data):
    path.write_text(json.dumps(data, sort_keys=True) + "\n", encoding="utf-8")


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    directory = Path("/datasets/corpus-v1")
    directory.mkdir(parents=True)
    split_sizes = {"train": 8192 * 129, "eval": 4096 * 129}
    manifest = dict(format="corpus-v1", vocab_size=4096, sequence_length=128, files={})
    for index, (split, count) in enumerate(split_sizes.items()):
        rng = np.random.Generator(np.random.PCG64(20261202 + index))
        tokens = rng.integers(0, 4096, size=count, dtype=np.uint16)
        name = f"{split}.bin"
        tokens.astype("<u2").tofile(directory / name)
        manifest[f"{split}_tokens"] = count
        manifest["files"][name] = sha(directory / name)
    save(directory / "tokenizer.json", {"format": "generated-token-ids", "vocab_size": 4096})
    manifest["files"]["tokenizer.json"] = sha(directory / "tokenizer.json")
    save(directory / "manifest.json", manifest)
    lock = Path("/opt/osprey/runtime-lock.json")
    lock.parent.mkdir(parents=True)
    save(lock, dict(format="f3-runtime-v1", cpu_isa="x86-64-v3",
                    base_image_id=sys.argv[1], python_version=platform.python_version(),
                    torch_version=torch.__version__, numpy_version=np.__version__,
                    safetensors_version=importlib.metadata.version("safetensors"),
                    dataset_manifest_sha256=sha(directory / "manifest.json")))


if __name__ == "__main__":
    main()
