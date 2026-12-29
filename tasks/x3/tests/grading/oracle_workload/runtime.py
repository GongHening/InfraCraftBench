# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable frozen-runtime checks shared by the rollout and trainer entry scripts.

Import this module before torch: it refuses to continue unless the determinism
environment is exactly as specified in task/interfaces/environment.md.
"""
from __future__ import annotations

import importlib.metadata
import json
import os
from pathlib import Path
import platform

DETERMINISM_ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2",
                   "ATEN_CPU_CAPABILITY": "avx2", "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
RUNTIME_LOCK = Path("/opt/rlpost/runtime-lock.json")
DATASET = Path("/datasets/rlprompts-v1")
WORKLOAD = Path("/opt/rlpost/workload")

for _key, _value in DETERMINISM_ENV.items():
    if os.environ.get(_key) != _value:
        raise RuntimeError("determinism environment mismatch: " + _key)


def check_runtime() -> dict:
    """Validate the evaluator runtime lock against the running interpreter; return versions."""
    import numpy
    import torch
    lock = json.loads(RUNTIME_LOCK.read_text(encoding="utf-8"))
    if lock.get("format") != "x3-runtime-v1" or lock.get("cpu_isa") != "x86-64-v3":
        raise RuntimeError("unfrozen runtime")
    versions = {"python_version": platform.python_version(), "torch_version": torch.__version__,
                "numpy_version": numpy.__version__, "safetensors_version": importlib.metadata.version("safetensors")}
    for key, value in versions.items():
        if lock.get(key) != value:
            raise RuntimeError("runtime version mismatch: " + key)
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    torch.use_deterministic_algorithms(True)
    return {"lock": lock, "versions": versions}
