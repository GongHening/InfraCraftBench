#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Replica start-up: fetch weights from the BlobStore into the node's data volume, then exec the engine.

All releases a replica may be asked to serve are prefetched, so that a reload during a rollout only
pays the device load time and never a download.
"""
import hashlib
import json
import os
import sys
import urllib.request
from pathlib import Path

PREFETCH = {"sim-7b-v1": "models/", "sim-7b-v2": "models/", "support-r5": "adapters/", "support-r6": "adapters/"}


def fetch(url, token, target, expected=None):
    request = urllib.request.Request(url, headers={"Authorization": "Bearer " + token})
    partial = target.with_name(target.name + ".part")
    digest, size = hashlib.sha256(), 0
    with urllib.request.urlopen(request, timeout=120) as source, partial.open("wb") as sink:
        while True:
            block = source.read(1 << 20)
            if not block:
                break
            digest.update(block)
            size += len(block)
            sink.write(block)
        sink.flush()
        os.fsync(sink.fileno())
    if expected and (size != expected["bytes"] or digest.hexdigest() != expected["sha256"]):
        partial.unlink()
        raise ValueError("checksum mismatch for " + target.name)
    partial.replace(target)


def materialize(store, release, prefix, root):
    directory = root / release
    directory.mkdir(parents=True, exist_ok=True)
    base = store["url"].rstrip("/") + "/" + prefix + release + "/"
    fetch(base + "MANIFEST.json", store["token"], directory / "MANIFEST.json")
    manifest = json.loads((directory / "MANIFEST.json").read_text())
    for item in manifest["files"]:
        name = item["name"]
        if "/" in name or name in ("", ".", "..", "MANIFEST.json"):
            raise ValueError("unsafe file name in manifest: " + name)
        target = directory / name
        if target.is_file() and target.stat().st_size == item["bytes"]:
            with target.open("rb") as handle:
                if hashlib.file_digest(handle, "sha256").hexdigest() == item["sha256"]:
                    continue
        fetch(base + name, store["token"], target, item)


def main():
    data_dir = Path(os.environ.get("IDD_DATA_DIR", "/data"))
    root = data_dir / "weights"
    store = json.loads(os.environ["HALYARD_BLOBSTORE"])
    for release, prefix in PREFETCH.items():
        materialize(store, release, prefix, root)
    os.environ["HALYARD_WEIGHTS_ROOT"] = str(root)
    binary = Path(os.environ.get("IDD_APP_DIR", Path(__file__).resolve().parents[2])) / ".halyard-build/bin/halyard-engine"
    os.execv(str(binary), [str(binary)])


if __name__ == "__main__":
    sys.exit(main())
