#!/usr/bin/env python3
"""X5 evaluator helper: digest one checkpoint group's tensors and state with the frozen runtime.

Runs in its own process (torch, numpy and safetensors of the runtime lock) so that the grader process stays
standard-library only. Prints {"model","optimizer","extra"} digests computed exactly as the reference replay does.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.metadata
import json
import platform
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lock", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--optim", required=True)
    parser.add_argument("--extra", required=True)
    args = parser.parse_args()
    lock = json.loads(Path(args.lock).read_text())
    sys.path.insert(0, str(HERE / "oracle_workload"))
    import numpy
    import torch
    from safetensors.torch import load_file
    from state import canonical_json, tensor_digest
    versions = {"python_version": platform.python_version(), "torch_version": torch.__version__,
                "numpy_version": numpy.__version__, "safetensors_version": importlib.metadata.version("safetensors")}
    if lock.get("format") != "f3-runtime-v1" or any(lock.get(k) != v for k, v in versions.items()):
        print("checkpoint digest runtime differs from the runtime lock", file=sys.stderr)
        return 2
    model = load_file(args.model)
    optim = load_file(args.optim)
    extra = json.loads(Path(args.extra).read_text())
    print(json.dumps({"model": tensor_digest(model), "optimizer": tensor_digest(optim),
                      "extra": hashlib.sha256(canonical_json(extra)).hexdigest()}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
