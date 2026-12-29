"""Write the f3-runtime-v1 lock of the frozen interpreter and corpus of an image (runs during the image build).

    python3 write-lock.py --assets f3assets.py --runtime /opt/infracraftbench/f3rt --corpus /datasets/corpus-v1 --out LOCK

`f3assets.py` is a copy of shared/cbtools/runtime/f3/assets.py: the lock is computed by the same code a
grading run verifies it with. The image holds no other repository code, so this script loads that copy by
its file name.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
from pathlib import Path
import sys


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--runtime", type=Path, required=True)
    parser.add_argument("--corpus", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    a = parser.parse_args()
    spec = importlib.util.spec_from_file_location("f3assets", a.assets)
    assets = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(assets)
    lock = assets.make_lock(a.runtime, a.corpus)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(json.dumps(lock, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"runtime_lock": str(a.out), "image_digest": lock["image_digest"],
                      "dataset_manifest_sha256": lock["dataset_manifest_sha256"]}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
