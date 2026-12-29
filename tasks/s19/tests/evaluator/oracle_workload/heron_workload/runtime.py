# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Frozen-runtime checks shared by stage processes and the evaluator reference."""
from __future__ import annotations

import importlib.metadata
import json
import os
from pathlib import Path
import platform

DETERMINISM_ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2",
                   "ATEN_CPU_CAPABILITY": "avx2", "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
DEFAULT_LOCK = "/opt/heron/runtime-lock.json"


def check_environment(environ=None) -> None:
    environ = os.environ if environ is None else environ
    for key, value in DETERMINISM_ENV.items():
        if environ.get(key) != value:
            raise RuntimeError("determinism environment mismatch: " + key)


def runtime_versions() -> dict:
    import numpy
    import torch
    return {"python_version": platform.python_version(), "torch_version": torch.__version__,
            "numpy_version": numpy.__version__,
            "safetensors_version": importlib.metadata.version("safetensors")}


def check_lock(path: str | os.PathLike = DEFAULT_LOCK) -> dict:
    lock = json.loads(Path(path).read_text())
    if lock.get("format") != "f3-runtime-v1" or lock.get("cpu_isa") != "x86-64-v3":
        raise RuntimeError("runtime lock is not a frozen f3-runtime-v1 x86-64-v3 lock")
    for key, value in runtime_versions().items():
        if lock.get(key) != value:
            raise RuntimeError("runtime version differs from lock: " + key)
    return lock


def configure(lock_path: str | os.PathLike = DEFAULT_LOCK) -> dict:
    """Verify the frozen environment and pin torch to one deterministic thread."""
    check_environment()
    import torch
    lock = check_lock(lock_path)
    torch.set_num_threads(1)
    try:
        torch.set_num_interop_threads(1)
    except RuntimeError:
        if torch.get_num_interop_threads() != 1:
            raise
    torch.use_deterministic_algorithms(True)
    return lock
